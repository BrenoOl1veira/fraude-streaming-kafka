# Detecção de fraude em streaming com Kafka

Processa transações de cartão em tempo real: valida cada evento, aplica regras de fraude com base no histórico do cartão e grava transações e alertas no PostgreSQL.

```mermaid
flowchart LR
    P[Produtor] --> T[[transactions]]
    T --> C[Consumidor]
    C -->|válidos| D[(PostgreSQL<br/>transações e alertas)]
    C -->|inválidos| Q[[transactions.dlq]]
```

## O que o projeto demonstra

- **Nenhum evento perdido ou contado em dobro no banco:** o offset só é confirmado depois do banco, e a chave primária descarta eventos relidos.
- **Fila de rejeitados (DLQ):** um evento inválido não trava o fluxo. Ele é publicado com o erro e a posição de origem nos cabeçalhos.
- **Ordem por cartão:** o cartão é a chave da mensagem, então seus eventos caem sempre na mesma partição.
- **Estado durável:** o histórico usado pelas regras fica no banco, então reiniciar o consumidor não apaga a memória.

## Regras

| Regra | Condição |
|---|---|
| `velocidade` | 5 ou mais transações do cartão em 60 segundos |
| `viagem_impossivel` | Estados diferentes em até 10 minutos |
| `valor_atipico` | Valor acima de 10 vezes a média das últimas 20 transações (mínimo de 5 no histórico) |

## Como executar

Requer Docker.

```bash
docker compose --profile app up --build -d
docker compose logs -f consumer
```

O produtor publica cerca de 5 mil transações sintéticas, com fraudes, duplicatas e eventos inválidos incluídos de propósito. Para ver os alertas:

```bash
docker compose exec db psql -U fraude -c "select rule, count(*) from fraud_alerts group by rule order by rule"
```

Para encerrar e apagar os dados: `docker compose --profile app down -v`.

## Testes

```bash
pip install -e ".[dev]"
pytest                    # regras e validação, sem serviços
docker compose up -d --wait kafka db
PGHOST=localhost PGPORT=5434 PGUSER=fraude PGPASSWORD=fraude PGDATABASE=fraude pytest -m integration
```

A integração cobre o fluxo completo, a releitura do tópico inteiro e uma queda simulada no meio de um lote.

## Limites

- **A DLQ pode receber repetições.** Se o processo cair entre publicar o rejeitado e confirmar o offset, o evento é publicado de novo. O cabeçalho `source` permite identificá-lo.
- **Eventos atrasados não reavaliam os anteriores.** Cada transação é julgada com o histórico existente quando chega.
- **As regras são simples e fixas**, feitas para demonstrar o fluxo, e não para uso em um sistema real de prevenção.
- O Kafka roda com um único nó, sem replicação nem autenticação, apenas para desenvolvimento.
