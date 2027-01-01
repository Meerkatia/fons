<a href="https://meerkatia.github.io/ko/"><img src="docs/assets/meerkatia.svg" width="168" alt="Meerkatia"></a>

[설치](https://meerkatia.github.io/ko/#install) · [통합 데모](https://meerkatia.github.io/ko/#demo) · [사용 가이드](https://meerkatia.github.io/ko/projects/fons/)

<img src="docs/assets/meerkatia.webp" width="160" height="160" alt="Meerkatia · 수도교 · 수도교 기술자">

# fons

### 무엇이든 조회한다. 바이너리 하나로

<img src="docs/assets/terminal/fons.gif" width="760" alt="fons 0.8.0 실제 Bash 실행: users.csv와 shop.sqlite를 등록하고, 쿼리 하나로 둘을 조인해 요금제별 주문 수와 매출을 구한 뒤, 두 번째 쿼리에서 email 컬럼이 점 세 개로 가려지는 장면">

<sub>fons 0.8.0을 실제로 실행한 기록입니다. CSV 파일과 SQLite DB를 등록하고 쿼리 하나로 조인합니다. 이메일은 가려서 보여 줍니다. [녹화 방법](https://github.com/Meerkatia/meerkatia.github.io/tree/main/_demo/terminal)</sub>

fons는 데이터 소스를 한 번 등록하면 SQL 한 줄로 조회하고 다른 소스와 조인하게 해 주는 Go 단일 바이너리입니다. DuckDB가 안에 들어 있고, 서버나 데몬 없이 명령마다 실행하고 끝납니다.

[설치와 첫 쿼리](#첫-쿼리) · [English](README.md)

## 첫 쿼리

Linux 또는 macOS에서 다음 명령을 실행하세요. 샘플은 임시 폴더에만 등록됩니다.

```bash
curl -fsSL https://raw.githubusercontent.com/Meerkatia/fons/main/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
fons version
```

```bash
demo_dir=$(mktemp -d) && cd "$demo_dir" || exit 1
printf 'id,plan\n1,free\n2,paid\n3,free\n' > plans.csv
fons add demo_plans ./plans.csv --project
fons sql "select plan, count(*) as users from demo_plans group by plan order by plan" --format csv
```

결과는 `free,2`와 `paid,1`입니다. 에이전트에 fons 스킬을 설치하면 같은 폴더에서 “demo_plans의 요금제별 인원은?”이라고 물어볼 수 있습니다. 두 에이전트가 같은 스킬을 씁니다.

Claude Code에서는 대화창에 입력하세요.

```text
/plugin marketplace add Meerkatia/skills
/plugin install fons@meerkatia
```

Codex에서는 터미널에서 실행하고 새 세션을 여세요.

```sh
codex plugin marketplace add Meerkatia/skills
codex plugin add fons@meerkatia
```

## 실제 데이터 연결

```bash
fons add users ./exports/users.csv
fons add shop  'postgres://app:${SHOP_PG_PASSWORD}@db.internal/shop'
fons sql "select u.plan, count(*) from shop.public.orders o join users u on u.id = o.user_id group by 1"
```

- `fons ls` 최대 메모리 30 MB, `fons sql "select 42"` 64 MB, 바이너리 93 MB(Linux amd64). CI가 예산을 넘으면 실패합니다.
- 모든 쿼리에 메모리 상한(기본 1 GB, `--memory` 또는 `FONS_MEMORY`)과 스레드 수(`--threads` 또는 `FONS_THREADS`, 기본 전체 코어)를 둡니다. 넘치면 디스크로 내립니다. `--on`으로 보내는 쿼리는 그 엔진에서 돌아 노트북 자원을 거의 쓰지 않습니다.
- `fons add`는 위치만 보고 종류를 알아냅니다. DBeaver·DataGrip에서 복사한 JDBC URL, Redshift를 가리키는 `postgres://`(→ `redshift://`로 저장), 폴더(`./data` → `./data/*.csv`)도 받고, 무엇을 바꿨는지 알려 줍니다.
- 데이터베이스는 읽기 전용으로 붙고, 개인정보·비밀로 보이는 컬럼은 `•••`로 가려지며, 출력은 기본 1,000행에서 멈춥니다.
- 비밀번호는 설정 파일에 쓰지 않습니다. `${VAR}`로 적으면 쓸 때 환경 변수에서 읽습니다.
- 쿼리에 이름이 나온 소스에만 연결합니다.
- **Iceberg 테이블**은 REST 카탈로그(Cloudflare R2 Data Catalog, Polaris, Lakekeeper 등)를 `iceberg://` 소스로 붙여 읽습니다. 테이블의 현재 스냅샷만 읽으므로, 컴팩션으로 대체된 파일이나 삭제된 행을 폴더째 읽을 때처럼 다시 세지 않습니다. 예: `fons add lake 'iceberg://catalog.cloudflarestorage.com/<account>/<bucket>?warehouse=<account>_<bucket>&token=${R2_CATALOG_TOKEN}&data=s3://<bucket>/'`
- **언제 데이터인지 함께 답합니다.** Iceberg 테이블을 읽은 답에는 읽은 스냅샷의 커밋 시각, 지난 시간, ID가 붙습니다(예: `lake.seoul.bike_status_raw as of 2026-12-25T14:33:26Z, 4m ago, snapshot 3128…`). 감사 기록에도 남으므로 나중에 `AT (VERSION => 스냅샷 ID)`로 같은 데이터를 다시 읽을 수 있고, `AT (TIMESTAMP => TIMESTAMPTZ '2026-12-25 09:00:00+09')`로 지난 시점의 테이블도 읽습니다. 카탈로그가 스냅샷을 만료시키기 전까지 됩니다.
- **Kafka·Redpanda**는 `kafka://` 소스로 붙여 토픽, 파티션 오프셋, 컨슈머 그룹 지연을 SQL로 봅니다(`<소스>.main.topics`, `partitions`, `consumer_lag`). 컨슈머 그룹에 들어가거나 오프셋을 커밋하지 않고, 메시지 내용은 보여 주지 않습니다. Spark 체크포인트나 Hasta처럼 오프셋을 Kafka 밖에 두는 작업은 `consumer_lag`에 없습니다. 그 작업이 테이블에 오프셋을 함께 쓰면 두 소스를 조인해 지연을 구할 수 있습니다([예시](README.md#kafka-and-redpanda)).
- **Redshift, Trino, Presto(그리고 이들을 통한 Hive), Snowflake, Spark**는 쿼리를 그 엔진 안에서 실행하고 결과만 받아옵니다. 읽기 전용 한 문장만 허용하고, `READ ONLY` 트랜잭션이 있는 엔진에서는 그 안에서 돌리므로 서버도 쓰기를 거부합니다. Snowflake와 Spark에는 읽기 전용 트랜잭션이 없으니 읽기 전용 역할이나 토큰으로 연결하세요. 이 둘은 fons 옆에 함께 설치되는 플러그인(`fons-snowflake`, `fons-spark`)으로 연결합니다.

```bash
fons add wh   'redshift://me:${RS_PASSWORD}@cluster.xxx.ap-northeast-2.redshift.amazonaws.com:5439/dev'
fons add hive 'trino://me:${TRINO_PASSWORD}@trino.internal/hive/default'
fons add lake 'spark://spark-connect.internal:15002/sales?token=${SPARK_TOKEN}'
fons sql  --on hive "select dt, count(*) from events group by 1"
fons pull --on wh "select * from sales.orders" -o orders.parquet
```

## 명령

| 명령 | 하는 일 |
|---|---|
| `fons add <이름> <위치> [--kind K] [--project]` | 소스를 등록합니다. 종류는 위치를 보고 알아냅니다 |
| `fons ls [--json]` | 소스의 이름, 종류, 적용 범위, 위치를 보여 줍니다 |
| `fons rm <이름> [--project]` | 소스를 지웁니다 |
| `fons test <이름>` | 연결해서 조금 읽어 봅니다. 종료 코드 0은 정상, 1은 문제 있음, 2는 실행하지 못함입니다 |
| `fons tables <이름>[.<스키마>]` | 테이블과 추정 행 수, 파일이라면 컬럼과 타입을 보여 줍니다 |
| `fons peek <이름>[.<스키마>.<테이블>] [-n 5]` | 몇 행만 봅니다. 민감한 컬럼은 가립니다 |
| `fons sql "<쿼리>" [--format table\|csv\|json] [--max-rows N] [--no-mask]` | SQL을 실행합니다. `-`를 쓰면 표준 입력에서 쿼리를 읽습니다 |
| `fons sql --on <이름> "<쿼리>"` | 원격 소스(Redshift, Trino, Presto, Snowflake, Spark) 안에서 그 엔진의 SQL로 실행합니다 |
| `fons pull "<쿼리 또는 소스.테이블>" -o out.parquet [--on <이름>]` | 결과 전체를 `.parquet`, `.csv`, `.json`으로 저장합니다 |
| `fons mcp [--max-rows N] [--timeout 60s] [--no-mask]` | AI 에이전트에 읽기 전용 도구를 MCP(stdio)로 제공합니다 |
| `fons mcp --http 127.0.0.1:8765` | 같은 도구를 HTTP로 제공합니다. 로그인과 사람별 소스를 쓸 수 있습니다([가이드](docs/remote-mcp.md)) |
| `fons trust [--revoke]` | 이 프로젝트의 `.fons/sources.yaml`이 지금 내용 그대로 `${VAR}` 비밀값을 쓰도록 허용합니다 |
| `fons catalog [<이름>...] [--schema S] [--json]` | 소스마다 어떤 테이블이 있는지 보여 줍니다. arche 같은 도구가 쓰며, 이름만 나오고 정책이 막은 테이블은 빠집니다 |
| `fons log [--source S] [--since 24h] [--refused] [--json]` | 무엇을 누가(CLI 또는 MCP 클라이언트) 읽었고 무엇이 거절됐는지 보여 줍니다 |

`fons mcp`를 포함해 쿼리를 실행하는 명령은 모두 `--memory`(기본 `1GB` 또는 `$FONS_MEMORY`)와 `--threads`(기본 전체 코어 또는 `$FONS_THREADS`)를 받습니다.

## 지원 소스

| 위치 | 종류 |
|---|---|
| `./data/*.csv`, `.tsv`, `.json`, `.jsonl`, `.parquet`, `.xlsx`, 그리고 `s3://`, `gs://`, `https://` | `files` |
| `/`로 끝나는 폴더 | `files`, 하위 폴더까지 Parquet를 읽음 |
| `postgres://user:${VAR}@host/db` | `postgres` |
| `mysql://user:${VAR}@host/db` | `mysql` |
| `./app.sqlite`, `./app.db` | `sqlite` |
| `./local.duckdb` | `duckdb` |
| `iceberg://catalog-host/path?warehouse=W&token=${VAR}&data=s3://bucket/` (TLS가 없으면 `iceberg+http://`) | `iceberg` (R2 Data Catalog 같은 Iceberg REST 카탈로그. 테이블의 현재 또는 지난 스냅샷을 fons 안에서 읽음) |
| `kafka://user:${VAR}@host:9092?sasl=scram-sha-256` (TLS가 없으면 `kafka+plaintext://`) | `kafka` (Kafka 또는 Redpanda. 토픽, 오프셋, 컨슈머 지연만 보고 메시지 내용은 보여 주지 않음) |
| `redshift://user:${VAR}@host:5439/db` | `redshift` (원격에서 실행) |
| `trino://user:${VAR}@host/hive/default` (TLS가 없으면 `trino+http://`) | `trino` (원격에서 실행. 카탈로그를 통해 Hive, Iceberg, Delta) |
| `presto://user:${VAR}@host/hive/default` (TLS가 없으면 `presto+http://`) | `presto` (원격에서 실행) |
| `snowflake://user:${VAR}@account/db/schema?warehouse=WH&role=ROLE` | `snowflake` (`fons-snowflake` 플러그인을 거쳐 원격에서 실행) |
| `spark://host:15002/db?token=${VAR}` (또는 `sc://`) | `spark` (`fons-spark` 플러그인으로 Spark Connect에 연결해 원격에서 실행) |

HiveServer2, ClickHouse, BigQuery, SQL Server, Oracle은 아직 지원하지 않습니다. 등록하려고 하면 대신 쓸 방법을 알려 줍니다. 종류를 잘못 알아내면 `--kind`로 직접 정하세요.

## AI 에이전트에서 쓰기: `fons mcp`

AI 에이전트에는 `fons mcp`로 읽기 전용 도구 다섯 개(`list_sources`, `list_tables`, `describe`, `peek`, `query`)를 제공합니다. SELECT 한 문장만 실행되고, 등록한 소스 밖의 파일·네트워크 접근은 잠기며, 민감 컬럼은 가려지고 결과 행 수는 제한됩니다. 설정 방법은 [docs/mcp.md](docs/mcp.md)를 보세요.

토큰 사용량: 에이전트가 DB를 직접 읽을 때보다 fons를 거칠 때 토큰과 턴이 적게 듭니다. Claude Code(Sonnet)에 분석 질문 10개를 3번씩, 셸만 주거나 fons만 줘서 비교했습니다([bench/tokens](bench/tokens)). 로컬 SQLite 파일에서는 fons가 세션을 시작할 때 테이블과 컬럼을 미리 알려 주기 때문에 에이전트가 대개 쿼리 한 번으로 답했고, 입력 토큰이 `sqlite3`보다 29% 적었습니다(6,396 대 8,950, 턴 2 대 3). Redshift(Postgres로 대신한 환경)에서는 `psql`이 처음에 엉뚱한 스키마에서 테이블을 찾은 반면 fons는 `list_tables columns=true` 한 번으로 모든 테이블과 컬럼을 봤고, 입력 토큰이 21% 적었습니다(11,798 대 14,954). 정답은 fons가 모두 30/30이었습니다. 비용은 Redshift에서 같았고 로컬 파일에서는 fons가 9%쯤 비쌌습니다. 세션을 시작할 때 미리 보내는 스키마가 프롬프트 캐시에 쓰이는데, 두 턴짜리 세션에서는 캐시 쓰기 비용이 아낀 캐시 읽기보다 크기 때문입니다. 여기에 더해 읽기 전용 잠금, 마스킹, 소스 정책, 감사 기록이 함께 붙습니다.

arche와 함께 쓰면 차이가 더 커집니다. "순매출", "활성 고객"처럼 회사의 정의를 알아야 맞히는 질문 6개를 3번씩 물었습니다. 셸 에이전트에게는 분석 코드(SQL 모델 4개) 사본을 줬고, fons에는 같은 코드를 arche가 요약한 내용을 `fons mcp --context`로 넘겼습니다. 2026-12-16에 다시 잰 결과(Claude Code 2.1.348, Sonnet 5.5, arche 1.10.1)에서 fons + arche는 18/18 정답에 입력 토큰 6,366(중앙값), 턴 2, 비용 $0.174였고, 셸 + 코드는 18/18 정답에 12,543, 턴 4, $0.238이었습니다. 맥락 없이 fons만 쓰면 18개 모두 틀렸습니다. SQL 모델이 200개인 TPC-H에서는 fons + arche가 18/18 정답에 8,510토큰, $0.152, 셸 + 코드가 18/18에 22,328토큰, $0.305, fons만 쓴 경우가 3/18이었습니다. 두 저장소 모두 작고 정의가 전부 SQL에 있습니다.

[Libra](https://github.com/Meerkatia/de-arsenal/tree/main/packages/libra)(de-arsenal)로 변경을 머지 전에 확인할 때도 비교했습니다. Libra는 SQL 모델의 이전 버전과 새 버전을 fons 소스 안에서 실행하고 건수와 합계만 돌려줍니다. 두 커밋의 arche 실행 결과를 주면, 조건이 바뀐 필터처럼 차이의 원인일 가능성이 있는 줄도 알려 줍니다. 마지막 커밋에서 모델 하나를 바꾼 저장소를 주고 이 변경이 결과를 어떻게 바꾸는지 물었습니다. 변경은 5건(결과가 바뀌지 않는 리팩터링 1건 포함)이고 각각 3번씩 실행했습니다. `libra diff` + fons + arche는 15/15 정답에 입력 토큰 9,006(중앙값), 턴 3, 비용 $0.122였고, 셸 + `sqlite3` + `git`은 15/15 정답에 12,714, 턴 4, $0.179였습니다. 입력 토큰은 29%, 비용은 32% 적습니다. Libra 에이전트의 셸은 `libra`, `git`, `cat`만 실행할 수 있어서 DB에 직접 접근하지 않았습니다. 변경이 작고 데이터가 로컬 파일이었으므로 큰 모델이나 원격 웨어하우스는 측정하지 않았습니다.

원격으로 쓰려면 `fons mcp --http 127.0.0.1:8765`로 같은 도구를 MCP Streamable HTTP로 엽니다. 앞에 Cloudflare Tunnel + Access(또는 OAuth 제공자)를 두면 로그인한 사람마다 `server.yaml`에 적은 소스만 보이고, 모든 호출이 이름과 함께 기록됩니다. 로그인 설정이 없으면 이 컴퓨터에서만 접속됩니다. 가이드: [docs/remote-mcp.md](docs/remote-mcp.md)

프로젝트의 `.fons/sources.yaml`은 내용을 확인하고 `fons trust`를 실행한 뒤에만 `${VAR}` 비밀값을 쓸 수 있습니다(파일이 바뀌면 다시 실행). 저장소 파일이 비밀값을 엉뚱한 호스트로 보내지 못하게 하기 위해서입니다. `fons sql`과 `fons pull`도 이제 SELECT 한 문장만 실행합니다.

```bash
claude mcp add fons -- /절대/경로/fons mcp
```

Claude Code 플러그인도 있습니다. `fons-mcp`는 이 MCP 서버와 도구 쓰는 법을 알려 주는 짧은 스킬을 함께 추가합니다. `fons`는 스킬만 있는 플러그인으로, Claude가 셸에서 fons 명령어(`fons tables`, `fons sql`)를 실행합니다. 마스킹, 정책, 조회 기록은 똑같이 적용됩니다. 둘 다 fons 바이너리는 없으니 아래 설치를 먼저 하고 `fons version`이 실행되는지 확인하세요. 플러그인이 무엇을 추가하고 데이터가 어디로 가는지는 [plugins/fons](plugins/fons/README.md)에 적었습니다.

```
/plugin marketplace add Meerkatia/skills
/plugin install fons@meerkatia
# 또는 /plugin marketplace add Meerkatia/fons
# /plugin install fons-mcp@fons
```

소스마다 `sources.yaml`에 `policy`를 직접 적으면 CLI와 에이전트 모두에 같은 규칙이 걸립니다. 읽을 수 있는 테이블(`allow`, `deny`), 항상 가릴 컬럼(`mask`), 답 하나의 최대 행 수(`max_rows`), 그리고 Redshift·Trino·Presto에서 EXPLAIN 추정 스캔 행 수가 넘으면 거절(`max_scan_rows`)입니다. fons가 확인할 수 없는 쿼리는 거절합니다. 모든 조회는 내 컴퓨터의 `~/.local/state/fons/audit.jsonl`에 남고 `fons log`로 봅니다(누가: CLI 또는 어느 MCP 클라이언트, 어떤 SQL, 몇 행, 거절 이유). fons 바이너리를 거친 조회만 남습니다. `sources.yaml`만 읽고 직접 접속하는 도구(예: Postgres나 Redshift 소스에서 실행한 Libra)의 조회는 남지 않습니다. 자세한 내용은 [docs/sources-yaml.md#policy](docs/sources-yaml.md#policy)를 보세요.

## 설치

Linux와 macOS의 amd64, arm64에서 쓸 수 있습니다.

```bash
curl -fsSL https://raw.githubusercontent.com/Meerkatia/fons/main/install.sh | sh   # SHA-256 확인
# 또는 Homebrew (이 저장소가 곧 tap입니다)
brew tap Meerkatia/fons https://github.com/Meerkatia/fons
brew install Meerkatia/fons/fons
```

설정 파일 규약은 [docs/sources-yaml.md](docs/sources-yaml.md)를 보세요.

상태: 초기 버전(0.x). 파일과 로컬 쿼리, 그리고 Postgres(Redshift 대신으로도 사용)·Trino·Presto·Spark·Iceberg REST 카탈로그·Redpanda는 CI에서 컨테이너로 테스트합니다. 실제 Redshift 클러스터, Hive 카탈로그, TLS와 SASL을 함께 쓰는 Kafka는 아직 검증 전입니다. Postgres·MySQL·SQLite는 처음 쓸 때 내려받는 DuckDB 확장을 거칩니다.
