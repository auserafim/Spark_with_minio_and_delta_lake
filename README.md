# Delta Lake CDF — POC de Ingestão Incremental

## 1. Objetivo

Laboratório local e open source que demonstra `CSV → Landing → file hash → Bronze → row hash → MERGE Silver → CDF → Gold`, usando Docker Compose, Spark local, Delta Lake e MinIO/S3A.

Esta implementação foi executada integralmente no daemon Docker local: build, healthchecks, MinIO, S3A, Delta, cinco entregas, CDF, DELETE, Gold, time travel e testes.

## 2. Regra de negócio assumida

Cada arquivo semanal é um **snapshot completo e autoritativo daquela semana**. Linha nova gera INSERT; linha alterada gera UPDATE; linha ausente gera DELETE; linha igual não muda. Em produção essa premissa precisa ser confirmada formalmente com o negócio — se o arquivo for apenas incremental, a regra de DELETE estará errada.

## 3. Toy Problem

Os cinco CSVs em `data/` cobrem W01 original, W02, reenvio idêntico, correção com UPDATE/INSERT e remoção. A chave lógica é `(year, week, id)`.

## 4. Arquitetura

```mermaid
flowchart LR
  A[Fornecedor] --> B[MinIO Landing imutável]
  B --> C[SHA-256 do arquivo]
  C -->|Duplicado| X[Control: DUPLICATE_SKIPPED]
  C -->|Novo| D[Bronze Delta append-only]
  D --> E[Row hash de produto e valor]
  E --> F[MERGE seletivo]
  F --> G[Silver Delta]
  G --> H[Transaction Log]
  H --> I[CDF]
  I --> J[Semanas impactadas]
  J --> K[Gold features_semanais]
```

CDF não compara arquivos e não executa MERGE, UPDATE ou DELETE. O pipeline faz isso; o log Delta versiona a transação; o CDF expõe suas mudanças de linha.

## 5. Pré-requisitos

Docker com Compose, daemon ativo, `make`, 4 GB de memória livre e portas 9000/9001 disponíveis. Copie `.env.example` para `.env` e troque credenciais se necessário (o repositório já traz um `.env` local ignorado pelo Git).

Versões: Spark 3.5.3, Delta 3.3.2, Hadoop embarcado 3.3.4, `hadoop-aws` 3.3.4 e AWS SDK bundle 1.12.262. O pareamento Hadoop/hadoop-aws é intencional.

## 6. Estrutura do projeto

- `docker-compose.yml`, `Dockerfile.spark`, `conf/`: infraestrutura e configuração.
- `data/`: snapshots toy.
- `src/process_delivery.py`: hash, Bronze, MERGE, CDF, Gold e Control.
- `src/show_*.py`: inspeção didática; `tests/test_poc.py`: asserts reais.
- `scripts/` e `Makefile`: interface operacional.

## 7. Subindo o ambiente

```bash
make build
make up
make init
```

`make up` espera o healthcheck do MinIO, cria os buckets pelo `mc` e só então inicia Spark. `make init` é seguro e idempotente.

## 8. Validando MinIO

Abra `http://localhost:9001` ou execute `docker compose run --rm --entrypoint /bin/sh mc -c 'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls local'`. Devem existir `landing` e `lakehouse`; a API está em `http://localhost:9000`.

## 9. Validando Spark + Delta + S3A

```bash
make validate
```

O comando imprime versões, escreve/lê Parquet por S3A e escreve/lê Delta. O resultado final esperado é `OK: MinIO + S3A + escrita/leitura Parquet + Delta Lake`.

## 10. Passo 1 — W01

`make demo` envia W01 delivery 001 para `landing/year=2026/week=01/delivery=001/data.csv`. Esperado: 3 inserts no CDF e três linhas na Silver.

## 11. Passo 2 — W02

Delivery 002 adiciona ids 4 e 5. Esperado: Silver com cinco linhas e CDF da transação com dois inserts.

## 12. Passo 3 — Reenvio idêntico

Delivery 003 tem o mesmo SHA-256 da 001. Esperado: `DUPLICATE_SKIPPED`, uma linha nova somente na Control e nenhuma versão nova em Bronze/Silver/Gold.

## 13. Passo 4 — W01 corrigida

| id | antes | depois | ação |
|---:|---:|---:|---|
| 1 | 100 | 100 | UNCHANGED |
| 2 | 200 | 250 | UPDATE |
| 3 | 300 | 300 | UNCHANGED |
| 6 | — | 600 | INSERT |

CDF esperado: id 2 `update_preimage` 200, id 2 `update_postimage` 250 e id 6 `insert`. Ids 1 e 3 não aparecem.

## 14. Passo 5 — DELETE

Delivery 005 omite id 3 do snapshot W01. A cláusula `WHEN NOT MATCHED BY SOURCE` é limitada por `year=2026 AND week=1`; portanto remove id 3 e preserva W02. CDF esperado: um `delete`.

## 15. Idempotência

`make test` chama novamente delivery 005 e verifica que as versões de Control, Bronze e Silver, a contagem e o estado não mudam. Uma delivery física já gravada também não é sobrescrita na Landing.

## 16. File Hash

O SHA-256 é calculado em streaming sobre os bytes no MinIO. Nome, tamanho e ETag não são usados como identidade.

## 17. Row Hash

É `sha2(to_json(struct(produto, valor)), 256)`, determinístico e seguro para NULL. Metadados de entrega não entram no hash.

## 18. File Hash x Row Hash

File hash elimina um arquivo semanal repetido antes da Bronze. Row hash evita UPDATE de linhas inalteradas durante o MERGE de um arquivo realmente diferente.

## 19. MERGE

A correspondência usa `(year, week, id)`. UPDATE só ocorre quando os hashes não são iguais de forma NULL-safe; INSERT cobre chaves novas; DELETE é sempre restrito à semana corrente.

## 20. Delta Transaction Log

O MERGE é quem modifica Silver. O `_delta_log` registra atomicamente a operação e cria a versão; CDF é uma visão das mudanças registradas.

## 21. Delta Versions

Uma versão pertence a uma tabela, não a uma semana ou linha. Execute `make histories`.

## 22. Versionamento independente das camadas

```text
CONTROL  v0 → v1 → v2 → v3 → v4
BRONZE   v0 → v1 → v2 → v3
SILVER   v0 → v1 → v2 → v3 → v4
GOLD     v0 → v1 → v2 → v3
```

Os números acima são apenas uma representação: operações e versões efetivas são mostradas pelo history. Não existe obrigação de Bronze N corresponder a Silver N ou Gold N.

## 23. CDF

`make cdf` mostra `insert`, `update_preimage`, `update_postimage`, `delete`, `_commit_version` e `_commit_timestamp`. O processamento descobre a versão antes/depois e lê somente a versão produzida pelo MERGE; a Control persiste essa associação.

## 24. CDF x Time Travel

Time Travel responde “como estava a tabela na versão?”. CDF responde “o que mudou na transação?”. `make histories` mostra Silver na versão 1 e na atual.

## 25. Control Table

Em `s3a://lakehouse/control/deliveries`, registra ano, semana, delivery, arquivo, hash, chegada, status, versões Bronze/Silver e mensagem. Falhas antes de uma transação consistente aparecem no log do job; numa evolução produtiva, envolva o fluxo com tratamento que persista `FAILED` em uma control store independente.

## 26. Feature Engineering

O CDF do commit identifica as semanas impactadas. Apenas elas são agregadas da Silver e aplicadas via MERGE em Gold: `total_registros`, `valor_total`, `valor_medio`. Não usa Feast.

## 27. Demonstração completa

```bash
make reset
make up
make validate
make demo
make histories
make cdf
```

`make demo` é deliberadamente de uso único após reset, pois Landing é imutável.

### Laboratório passo a passo

Para observar cada entrega, alteração da Silver e commit CDF separadamente, use o roteiro abaixo em vez de `make demo`.

#### 1. Preparar um ambiente limpo

```bash
make reset
make up
make validate
```

Confira os containers:

```bash
docker --context default compose ps
```

O MinIO Console fica em `http://localhost:9001`. As credenciais padrão do `.env.example` são `minioadmin` / `minioadmin123`.

#### 2. W01 original — delivery 001

Envie o arquivo para a Landing imutável:

```bash
docker --context default compose run --rm \
  --entrypoint /bin/sh mc \
  /scripts/upload_delivery.sh w01_v1.csv 2026 01 001
```

Processe a entrega:

```bash
docker --context default compose exec -T spark \
  /opt/spark/bin/spark-submit \
  /app/src/process_delivery.py 2026 01 001 w01_v1.csv
```

Resultado esperado:

```text
BRONZE: +3 registros
CDF: INSERT id=1 valor=100.00
CDF: INSERT id=2 valor=200.00
CDF: INSERT id=3 valor=300.00
```

Visualize as camadas e versões:

```bash
make bronze
make silver
make cdf
make histories
```

Silver esperada:

| week | id | produto | valor |
|---:|---:|---|---:|
| 1 | 1 | A | 100 |
| 1 | 2 | B | 200 |
| 1 | 3 | C | 300 |

O que comprovamos: o primeiro snapshot foi preservado na Landing e Bronze; o MERGE inseriu três linhas na Silver; o CDF expôs três inserts.

#### 3. W02 — delivery 002

```bash
docker --context default compose run --rm \
  --entrypoint /bin/sh mc \
  /scripts/upload_delivery.sh w02_v1.csv 2026 02 002

docker --context default compose exec -T spark \
  /opt/spark/bin/spark-submit \
  /app/src/process_delivery.py 2026 02 002 w02_v1.csv
```

Resultado esperado:

```text
CDF: INSERT id=4 valor=400.00
CDF: INSERT id=5 valor=500.00
```

Inspecione novamente:

```bash
make silver
make cdf
make histories
```

A Silver deve conter cinco registros: três em W01 e dois em W02. O CDF do novo commit contém somente os dois inserts de W02.

#### 4. Reenvio idêntico — delivery 003

Observe primeiro as versões atuais:

```bash
make histories
```

Faça upload e processe:

```bash
docker --context default compose run --rm \
  --entrypoint /bin/sh mc \
  /scripts/upload_delivery.sh w01_reenvio_igual.csv 2026 01 003

docker --context default compose exec -T spark \
  /opt/spark/bin/spark-submit \
  /app/src/process_delivery.py 2026 01 003 w01_reenvio_igual.csv
```

Resultado esperado:

```text
hash anterior: <sha256>
hash atual: <mesmo sha256>
RESULTADO: DUPLICATE_SKIPPED — Bronze e Silver não alteradas
```

Confirme:

```bash
make bronze
make silver
make histories
```

A Control ganha uma versão para registrar `DUPLICATE_SKIPPED`. Bronze, Silver e Gold não devem ganhar versões. Isso comprova que CDF não compara arquivos: a deduplicação aconteceu antes do MERGE.

#### 5. Correção da W01 — delivery 004

Estado anterior e novo snapshot:

| id | antes | depois | ação |
|---:|---:|---:|---|
| 1 | 100 | 100 | UNCHANGED |
| 2 | 200 | 250 | UPDATE |
| 3 | 300 | 300 | UNCHANGED |
| 6 | — | 600 | INSERT |

Execute:

```bash
docker --context default compose run --rm \
  --entrypoint /bin/sh mc \
  /scripts/upload_delivery.sh w01_v2_corrigido.csv 2026 01 004

docker --context default compose exec -T spark \
  /opt/spark/bin/spark-submit \
  /app/src/process_delivery.py 2026 01 004 w01_v2_corrigido.csv
```

CDF esperado:

```text
CDF: UPDATE_PREIMAGE id=2 valor=200.00
CDF: UPDATE_POSTIMAGE id=2 valor=250.00
CDF: INSERT id=6 valor=600.00
```

Confira:

```bash
make silver
make cdf
make histories
```

Silver W01 esperada:

| id | produto | valor |
|---:|---|---:|
| 1 | A | 100 |
| 2 | B | 250 |
| 3 | C | 300 |
| 6 | F | 600 |

Os ids 1 e 3 não devem aparecer no CDF desse commit. Isso comprova que `row_hash` e o UPDATE condicional impedem atualizações desnecessárias.

#### 6. Remoção na W01 — delivery 005

```bash
docker --context default compose run --rm \
  --entrypoint /bin/sh mc \
  /scripts/upload_delivery.sh w01_v3_delete.csv 2026 01 005

docker --context default compose exec -T spark \
  /opt/spark/bin/spark-submit \
  /app/src/process_delivery.py 2026 01 005 w01_v3_delete.csv
```

Resultado esperado:

```text
CDF: DELETE id=3 valor=300.00
```

Confirme o estado final:

```bash
make silver
make cdf
make histories
```

W01 deve conter somente ids 1, 2 e 6. W02 deve continuar contendo ids 4 e 5. O predicado do DELETE é limitado à semana processada.

#### 7. Testar idempotência

Reexecute a delivery 005 sem fazer outro upload:

```bash
docker --context default compose exec -T spark \
  /opt/spark/bin/spark-submit \
  /app/src/process_delivery.py 2026 01 005 w01_v3_delete.csv
```

Resultado esperado:

```text
RESULTADO: ALREADY_RECORDED (PROCESSED)
```

Execute `make histories` antes e depois se quiser comparar as versões. Control, Bronze, Silver e Gold não devem mudar nesse reprocessamento.

#### 8. Executar os asserts finais

```bash
make test
```

Resultado esperado:

```text
OK: 15 cenários/asserts principais, CDF, time travel, Gold e idempotência validados
```

Para repetir o laboratório desde o início:

```bash
make reset
make up
```

## 28. Testes

```bash
make test
```

Os asserts cobrem contagens após os cenários (via CDF por delivery), duplicata fora da Bronze, UPDATE/INSERT seletivos, ausência de updates nos ids 1/3, DELETE, preservação de W02, CDF habilitado, time travel, Gold e reprocessamento idempotente.

## 29. Reset do ambiente

`make reset` executa `docker compose down -v`; isso apaga apenas o volume nomeado `minio-data` desta POC. Depois use `make up`.

## 30. Troubleshooting

| Sintoma | Causa provável | Diagnóstico | Solução |
|---|---|---|---|
| MinIO indisponível | container/daemon parado | `docker compose ps` | inicie Docker; `make up` |
| bucket ausente | `mc` não concluiu | `docker compose logs mc` | `make init` |
| `ClassNotFound S3AFileSystem` | jar ausente | liste `/opt/spark/jars/hadoop-aws*` | `make build` sem cache antigo |
| erro `hadoop-aws`/AWS SDK | versões incompatíveis | `make validate` e logs | mantenha 3.3.4/1.12.262 |
| Delta extension/catalog | config não montada | veja `/opt/spark/conf/spark-defaults.conf` | recrie o Spark |
| erro Maven/JAR no build | rede/proxy | `docker compose build --no-cache` | libere Maven Central/proxy |
| portas ocupadas | outro serviço | `ss -ltnp \| grep -E ':9000\|:9001'` | pare-o ou altere portas |
| permissão Docker | socket/daemon | `docker info` | inicie Docker/corrija grupo |
| containers antigos | estado incompatível | `docker compose ps -a` | `make reset && make build` |
| reset falha | daemon parado | `docker info` | inicie o daemon e repita |

## 31. O que a POC comprova

Separação Landing/Bronze/Silver, deduplicação de arquivo, detecção seletiva de linha, MERGE seguro por semana, versionamento independente, CDF, time travel e consumo downstream incremental.

## 32. O que a POC NÃO representa

Não é arquitetura enterprise: não cobre concorrência multiwriter, catálogo, segurança, observabilidade, retenção/VACUUM, schema evolution, qualidade abrangente, retry distribuído ou recovery transacional entre quatro tabelas.

## 33. Evolução para produção

Validar a semântica de snapshot; usar IDs de evento e control store robusta; segredos externos; catálogo e permissões; contratos/schema quarantine; lock/concurrency; métricas e alertas; políticas CDF/VACUUM; testes de volume e disaster recovery.

## 34. Resumo mental

Arquivo igual para na Control. Arquivo novo entra na Bronze. Row hash diz quais linhas mudaram. MERGE altera Silver. Delta cria a versão. CDF expõe somente mudanças. Gold recalcula somente semanas impactadas.

### Checklist final

- [x] Landing imutável
- [x] file_hash
- [x] Bronze append-only
- [x] row_hash
- [x] MERGE seletivo
- [x] INSERT
- [x] UPDATE
- [x] DELETE
- [x] Delta versioning
- [x] CDF
- [x] Time Travel
- [x] idempotência
- [x] consumo incremental downstream
