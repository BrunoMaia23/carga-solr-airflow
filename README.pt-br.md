[English](README.md)

# Carga de CSV no Solr com Airflow

Uma DAG semanal do Airflow limpa um CSV de alunos com pandas e indexa o resultado no Apache Solr. Tudo roda na máquina local com Docker Compose: Airflow com CeleryExecutor, Redis como broker, PostgreSQL como metastore, um worker Celery e o Solr. Feito em julho de 2025 para um desafio técnico.

O que mostra: DAG do Airflow com tarefas em Python puro, executor distribuído em Docker Compose, carga idempotente no Solr e uma lista honesta do que falta para produção.

É uma carga em lote pequena, mantida como foi entregue, ainda sem testes automatizados nem CI. A seção [O que eu mudaria hoje](#o-que-eu-mudaria-hoje) lista o que falta.

## Como rodar

Precisa de Docker com Compose.

```bash
git clone https://github.com/BrunoMaia23/carga-solr-airflow.git
cd carga-solr-airflow/docker
docker compose -f docker-compose-solr.yml up -d
docker compose -f docker-compose-airflow.yml up --build -d
```

- Airflow: http://localhost:8080
- Solr: http://localhost:8983/solr

> [!WARNING]
> Só para demonstração local. O arquivo de compose cria uma conta de administrador padrão para o Airflow e traz senhas fixas e uma chave Fernet fixa. Entre com a conta definida em `docker/docker-compose-airflow.yml`, não exponha essas portas fora da sua máquina e não reaproveite esses valores em lugar nenhum.

O Airflow leva uns dois minutos para subir. A DAG `solr_pipeline` já nasce ativa e roda uma vez sozinha; use Trigger DAG para rodar de novo. No Solr, abra `alunos_collection` e consulte `q=*:*`: o arquivo de exemplo gera 78 documentos.

Para parar:

```bash
docker compose -f docker-compose-airflow.yml down
docker compose -f docker-compose-solr.yml down
```

As duas tarefas também rodam sem o Airflow. Na raiz do repositório (`cd ..` se ainda estiver em `docker/`):

```bash
pip install pandas pysolr
python scripts/format_csv.py data/alunos.csv data/alunos_clean.csv
python scripts/load_to_solr.py http://localhost:8983/solr/alunos_collection data/alunos_clean.csv
```

_Conferido contra o código em dezembro de 2026; a pilha não foi executada de novo nesta atualização._

## Arquitetura

```mermaid
flowchart LR
    csv["data/alunos.csv<br/>78 linhas sintéticas"] --> fmt
    subgraph dag["DAG solr_pipeline, semanal"]
        fmt["format_csv<br/>pandas"] --> clean["data/alunos_clean.csv"] --> load["load_to_solr<br/>pysolr"]
    end
    load --> solr[("Solr 8.11<br/>alunos_collection")]

    sched["Container do Airflow:<br/>scheduler (+ webserver)"] -- "scheduler enfileira as tarefas" --> redis[("Redis<br/>broker")]
    redis --> worker["Worker Celery"]
    worker -. "executa" .-> fmt
    worker -. "executa" .-> load
    sched --- pg[("PostgreSQL<br/>metastore e result backend")]
    worker --- pg
```

São cinco containers: PostgreSQL, Redis, Solr, um container do Airflow com webserver e scheduler, e um worker Celery. As pastas `airflow/dags`, `scripts` e `data` são montadas nos dois containers do Airflow.

| Caminho | O que é |
| --- | --- |
| `airflow/dags/solr_pipeline_dag.py` | A DAG: duas tarefas `PythonOperator` em sequência |
| `scripts/format_csv.py` | Tarefa de limpeza (pandas) |
| `scripts/load_to_solr.py` | Tarefa de carga (pysolr) |
| `docker/` | Dois arquivos de compose e o `requirements.txt` |
| `data/alunos.csv` | Entrada sintética |

## Decisões

- **As tarefas são funções Python comuns.** `format_csv` e `load_to_solr` recebem caminhos e uma URL como argumentos e têm entrada por linha de comando. A DAG só liga uma na outra, então dá para rodar e depurar sem o Airflow.
- **Rodar de novo não duplica.** O id do documento no Solr é o nome do aluno mais a data de nascimento, então uma segunda carga sobrescreve os mesmos documentos. Funciona aqui porque as 78 linhas têm 78 pares distintos de nome e data. Com gente de verdade, dois alunos com o mesmo nome e a mesma data virariam um só: dado real pede uma chave real.
- **A limpeza descarta, não conserta.** Linhas sem nome ou sem data de nascimento saem, os nomes perdem espaços nas pontas e ganham iniciais maiúsculas, datas que não convertem saem, e o log diz quantas linhas cada regra tirou.
- **Uma checagem de idade está desligada, e o código avisa.** O script calcula a idade pela data de nascimento. O filtro que comparava esse valor com a coluna de idade está comentado porque removia todas as linhas: as idades do arquivo não batem com as datas (primeira linha: 10 declarada, 12 calculada no arquivo de saída versionado). O Solr recebe a idade declarada.
- **Uma nova tentativa, sem backfill.** Cada tarefa tenta de novo uma vez depois de cinco minutos. A agenda é semanal e o catch-up está desligado.
- **CeleryExecutor para duas tarefas.** É mais estrutura do que duas tarefas em sequência precisam. Um LocalExecutor rodaria a mesma DAG sem Redis e sem worker separado.

## O que eu mudaria hoje

1. **Testar a limpeza.** Casos em pytest para nome ausente, data inválida e padronização de nome. O cálculo de idade lê a data de hoje; deveria receber uma data de referência para a saída ser reproduzível.
2. **Conferir os dados antes da carga.** Hoje uma linha que falha na conversão é impressa e pulada, e a tarefa termina com sucesso. Eu compararia linhas de entrada com linhas de saída, checaria se o id é único e faria a tarefa falhar quando a regra quebrasse. A regra de idade voltaria como checagem com tolerância, não como filtro.
3. **Fixar versões.** O Airflow está fixado em 2.5.1; o Solr (8.11) e o PostgreSQL (13) seguem tags de versão menor ou maior; o Redis usa `latest`. pandas e pysolr são instalados sem versão, com pip, toda vez que um container sobe. Eu construiria uma imagem a partir de um requirements com versões fixas.
4. **Um arquivo de compose só.** O compose do Airflow já declara o serviço do Solr, então o arquivo separado do Solr é duplicado. Eu manteria um arquivo e ordenaria a subida por health check, não por uma espera fixa de 20 segundos.
5. **Nada de dado gerado no git.** `data/alunos_clean.csv` é a saída da primeira tarefa e está versionado.
6. **Configuração fora do compose.** Senhas e a chave Fernet iriam para um arquivo de ambiente fora do git, com um arquivo de exemplo ao lado.
7. **Schema explícito no Solr.** O core é criado com o configset padrão do Solr, que adivinha o tipo dos campos pelos dados que recebe.

## Dados

`data/alunos.csv` é sintético e os alunos são fictícios: 78 linhas e 8 colunas (nome, idade declarada, série, nota média, endereço, nome do pai, nome da mãe, data de nascimento), com valores de exemplo como "Alice", "John Doe" e "123 Main St". As séries vão de 4 a 6, as idades declaradas de 9 a 11 e as datas de nascimento de agosto de 2012 a março de 2014. São 70 primeiros nomes distintos e nenhum par repetido de nome e data de nascimento.

## Autoria

Todo o código entrou em cinco commits, em 14 e 15 de julho de 2025, todos meus. Os commits seguintes mexem só neste README.

Este README foi rascunhado em dezembro de 2026 com o Claude Code como par de programação, num fluxo com vários agentes. Quem faz o quê está em [como eu trabalho com IA](https://github.com/BrunoMaia23/BrunoMaia23/blob/main/how-i-work-with-ai/README.pt-br.md).
