# Importa o módulo sys para acessar argumentos passados pela linha de comando.
import sys

# Importa datetime para registrar o momento em que a delivery chegou.
from datetime import datetime

# Importa as funções auxiliares do PySpark SQL usando o alias F.
from pyspark.sql import functions as F

# Importa DeltaTable para realizar operações como MERGE em tabelas Delta Lake.
from delta.tables import DeltaTable

# Importa funções, constantes e schemas definidos no módulo common.py.
from common import *


# Define a função responsável por processar uma nova delivery.
def process(year, week, delivery_id, source_file):

    # Cria/obtém uma SparkSession identificada pelo ID da delivery.
    s = spark(f"delivery-{delivery_id}")

    # Monta o caminho do arquivo CSV na camada Landing.
    landing = (
        f"s3a://landing/year={year}/week={week:02d}/"
        f"delivery={delivery_id}/data.csv"
    )

    # Registra o horário de chegada e calcula o SHA256 do arquivo recebido.
    arrived, file_hash = datetime.utcnow(), sha256_s3(s, landing)

    # Exibe o hash calculado para o arquivo.
    print(f"SHA256: {file_hash}")


    # Verifica se a tabela de controle já existe.
    if exists(s, CONTROL):

        # Carrega a tabela Delta de controle.
        control = s.read.format("delta").load(CONTROL)

        # Procura uma delivery com o mesmo ano, semana e delivery_id.
        known = (
            control
            .filter(
                (F.col("year") == year)
                & (F.col("week") == week)
                & (F.col("delivery_id") == delivery_id)
            )
            .limit(1)
            .collect()
        )

        # Verifica se essa delivery já foi registrada anteriormente.
        if known:

            # Exibe o status registrado anteriormente.
            print(f"RESULTADO: ALREADY_RECORDED ({known[0].status})")

            # Interrompe o processamento para evitar processar a mesma delivery novamente.
            return


        # Procura outra delivery da mesma semana que possua exatamente o mesmo hash.
        duplicate = (
            control
            .filter(
                (F.col("year") == year)
                & (F.col("week") == week)
                & (F.col("file_hash") == file_hash)
                & (F.col("status") == "PROCESSED")
            )
            .limit(1)
            .collect()
        )

        # Verifica se o mesmo conteúdo já foi processado anteriormente.
        if duplicate:

            # Registra a nova delivery como duplicada na tabela de controle.
            append_control(
                s,
                (
                    year,
                    week,
                    delivery_id,
                    source_file,
                    file_hash,
                    arrived,
                    "DUPLICATE_SKIPPED",
                    None,
                    None,
                    f"Mesmo conteúdo da delivery {duplicate[0].delivery_id}",
                ),
            )

            # Mostra o hash da delivery anterior e da delivery atual.
            print(
                f"hash anterior: {duplicate[0].file_hash}\n"
                f"hash atual: {file_hash}"
            )

            # Informa que nenhuma alteração foi feita nas camadas Bronze e Silver.
            print(
                "RESULTADO: DUPLICATE_SKIPPED — "
                "Bronze e Silver não alteradas"
            )

            # Encerra o processamento porque o conteúdo já existe.
            return


    # Lê o arquivo CSV da Landing usando o schema de negócio definido previamente.
    raw = (
        s.read
        .schema(BUSINESS_SCHEMA)
        .option("header", True)
        .csv(landing)
    )


    # Verifica se existe algum registro com ID nulo.
    if raw.filter(F.col("id").isNull()).limit(1).count():

        # Interrompe o processamento caso exista ID inválido.
        raise ValueError("CSV contém id inválido/nulo")


    # Agrupa os dados por ID e verifica se algum ID aparece mais de uma vez.
    if (
        raw
        .groupBy("id")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    ):

        # Interrompe o processamento se o snapshot possuir IDs duplicados.
        raise ValueError("Snapshot contém id duplicado")


    # Começa a construção dos dados que serão armazenados na camada Bronze.
    bronze = (

        # Parte dos dados brutos recebidos.
        raw

        # Adiciona o ano da delivery.
        .withColumn("year", F.lit(year))

        # Adiciona a semana da delivery.
        .withColumn("week", F.lit(week))

        # Adiciona o identificador da delivery.
        .withColumn("delivery_id", F.lit(delivery_id))

        # Registra o nome/caminho do arquivo de origem.
        .withColumn("source_file", F.lit(source_file))

        # Registra o hash do arquivo.
        .withColumn("file_hash", F.lit(file_hash))

        # Registra o momento da ingestão.
        .withColumn("ingestion_timestamp", F.current_timestamp())

        # Seleciona apenas as colunas que pertencem à camada Bronze.
        .select(
            "id",
            "produto",
            "valor",
            "year",
            "week",
            "delivery_id",
            "source_file",
            "file_hash",
            "ingestion_timestamp",
        )
    )


    # Acrescenta os novos registros à tabela Bronze.
    bronze.write.format("delta").mode("append").save(BRONZE)

    # Obtém a versão da tabela Bronze criada após o append.
    bronze_v = version(s, BRONZE)


    # Começa a preparação dos dados que serão enviados para a camada Silver.
    source = (

        # Parte novamente dos dados brutos.
        raw

        # Adiciona o ano.
        .withColumn("year", F.lit(year))

        # Adiciona a semana.
        .withColumn("week", F.lit(week))

        # Cria um hash baseado apenas nos atributos de negócio do registro.
        .withColumn(
            "row_hash",
            F.sha2(
                F.to_json(
                    F.struct("produto", "valor")
                ),
                256,
            ),
        )

        # Registra qual delivery originou o registro.
        .withColumn(
            "source_delivery_id",
            F.lit(delivery_id),
        )

        # Registra o arquivo que originou o registro.
        .withColumn(
            "source_file",
            F.lit(source_file),
        )

        # Registra quando o registro foi atualizado.
        .withColumn(
            "updated_at",
            F.current_timestamp(),
        )

        # Seleciona somente as colunas necessárias para a Silver.
        .select(
            "year",
            "week",
            "id",
            "produto",
            "valor",
            "row_hash",
            "source_delivery_id",
            "source_file",
            "updated_at",
        )
    )


    # Verifica se a tabela Silver ainda não existe.
    if not exists(s, SILVER):

        # Cria uma tabela Delta vazia usando o schema do DataFrame source.
        source.limit(0).write.format("delta").option(
            "delta.enableChangeDataFeed",
            "true",
        ).save(SILVER)


    # Obtém as propriedades configuradas na tabela Silver.
    props = (
        DeltaTable
        .forPath(s, SILVER)
        .detail()
        .select("properties")
        .first()[0]
    )

    # Garante que o Change Data Feed está habilitado.
    assert (
        props.get("delta.enableChangeDataFeed") == "true"
    ), "CDF não está habilitado"


    # Obtém a versão atual da Silver antes do MERGE.
    before = version(s, SILVER)

    # Cria uma referência DeltaTable para a Silver.
    target = DeltaTable.forPath(s, SILVER)


    # Cria um dicionário mapeando cada coluna para sua correspondente no source.
    columns = {
        c: f"s.{c}"
        for c in source.columns
    }


    # Inicia o MERGE entre a Silver existente e o snapshot recebido.
    (
        target
        .alias("t")

        # Define que um registro é o mesmo quando ano, semana e ID coincidem.
        .merge(
            source.alias("s"),
            "t.year=s.year AND "
            "t.week=s.week AND "
            "t.id=s.id",
        )

        # Atualiza registros existentes somente quando o conteúdo mudou.
        .whenMatchedUpdate(
            condition="NOT (t.row_hash <=> s.row_hash)",
            set=columns,
        )

        # Insere registros que chegaram no snapshot mas ainda não existem.
        .whenNotMatchedInsert(
            values=columns,
        )

        # Remove registros que existiam anteriormente naquela semana,
        # mas desapareceram do novo snapshot.
        .whenNotMatchedBySourceDelete(
            condition=f"t.year={year} AND t.week={week}"
        )

        # Executa efetivamente o MERGE.
        .execute()
    )


    # Obtém a nova versão da tabela Silver depois do MERGE.
    after = version(s, SILVER)


    # Lê somente as alterações produzidas pela nova versão da Silver.
    cdf = (
        s.read

        # Define o formato Delta.
        .format("delta")

        # Habilita leitura pelo Change Data Feed.
        .option("readChangeFeed", "true")

        # Define a versão inicial a ser lida.
        .option("startingVersion", after)

        # Define a versão final a ser lida.
        .option("endingVersion", after)

        # Carrega as mudanças da tabela Silver.
        .load(SILVER)
    )


    # Conta quantos inserts, updates e deletes aconteceram.
    counts = change_counts(cdf)


    # Mostra quantos registros foram adicionados à Bronze
    # e quais versões da Silver participaram da operação.
    print(
        f"BRONZE: +{raw.count()} registros "
        f"(version {bronze_v})\n"
        f"SILVER: version {before} -> {after}"
    )


    # Percorre as alterações registradas pelo CDF.
    for row in (
        cdf
        .orderBy("id", "_change_type")
        .select("id", "valor", "_change_type")
        .collect()
    ):

        # Exibe cada insert, update ou delete detectado.
        print(
            f"CDF: {row._change_type.upper()} "
            f"id={row.id} "
            f"valor={row.valor}"
        )


    # Descobre quais combinações de ano e semana foram afetadas.
    impacted = (
        cdf
        .select("year", "week")
        .distinct()
    )


    # Calcula novamente os agregados somente para as semanas afetadas.
    aggregates = (

        # Lê toda a Silver.
        s.read
        .format("delta")
        .load(SILVER)

        # Mantém somente os períodos que sofreram alguma alteração.
        .join(
            F.broadcast(impacted),
            ["year", "week"],
        )

        # Agrupa os registros por ano e semana.
        .groupBy("year", "week")

        # Calcula as métricas da camada Gold.
        .agg(

            # Número total de registros.
            F.count("*").alias("total_registros"),

            # Soma do valor dos registros.
            F.sum("valor").alias("valor_total"),

            # Média dos valores.
            F.avg("valor").alias("valor_medio"),
        )
    )


    # Verifica se a tabela Gold ainda não existe.
    if not exists(s, GOLD):

        # Cria a tabela Gold pela primeira vez.
        aggregates.write.format("delta").save(GOLD)

    # Caso a Gold já exista...
    else:

        # Atualiza somente os períodos recalculados.
        (
            DeltaTable
            .forPath(s, GOLD)
            .alias("t")

            # Relaciona registros da Gold por ano e semana.
            .merge(
                aggregates.alias("s"),
                "t.year=s.year AND t.week=s.week",
            )

            # Atualiza todas as colunas quando o período já existe.
            .whenMatchedUpdateAll()

            # Insere o período caso ele ainda não exista.
            .whenNotMatchedInsertAll()

            # Executa o MERGE na Gold.
            .execute()
        )


    # Registra que a delivery foi processada com sucesso.
    append_control(
        s,
        (
            year,
            week,
            delivery_id,
            source_file,
            file_hash,
            arrived,
            "PROCESSED",
            bronze_v,
            after,
            str(counts),
        ),
    )


    # Exibe o resultado final do processamento.
    print(
        f"RESULTADO: PROCESSED; "
        f"mudanças={counts}; "
        f"Gold recalculou somente {year}-W{week:02d}"
    )


# Verifica se o arquivo está sendo executado diretamente.
if __name__ == "__main__":

    # Verifica se foram passados exatamente quatro argumentos
    # além do nome do script.
    if len(sys.argv) != 5:

        # Interrompe o programa mostrando a forma correta de execução.
        raise SystemExit(
            "uso: process_delivery.py "
            "YEAR WEEK DELIVERY_ID SOURCE_FILE"
        )

    # Chama a função principal convertendo YEAR e WEEK para inteiros.
    process(
        int(sys.argv[1]),
        int(sys.argv[2]),
        sys.argv[3],
        sys.argv[4],
    )
