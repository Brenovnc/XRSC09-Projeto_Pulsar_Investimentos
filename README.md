# Sistema de Oportunidades de Investimento

Protótipo acadêmico para o Cenário 1 da disciplina de Sistemas Distribuídos - UNIFEI. O sistema simula uma corretora que ingere negociações em tempo real da Finnhub, detecta padrões de oportunidade com Apache Flink CEP e distribui alertas por perfil de investidor usando tópicos Apache Pulsar.

## 1. Descrição do projeto e cenário

O objetivo é demonstrar uma arquitetura distribuída em que a complexidade fica no middleware, não em servidores de aplicação centralizados. A Finnhub fornece eventos de mercado, o Pulsar desacopla produtores e consumidores por pub/sub, e o Flink CEP mantém estado temporal para reconhecer padrões em fluxos de eventos.

Perfis usados:

- Conservador: recebe oportunidades de estabilidade.
- Moderado: recebe oportunidades de volume elevado.
- Arrojado: recebe oportunidades de valorização rápida.

## 2. Arquitetura do sistema

1. Ingester Python: conecta ao WebSocket da Finnhub e publica trades no tópico `persistent://public/default/raw-market-events`.
2. Apache Pulsar: atua como barramento pub/sub e separa os fluxos por tópico.
3. Apache Flink CEP: consome eventos crus, aplica padrões temporais e publica oportunidades por perfil.
4. Notifiers Python: cada instância assina apenas o tópico do próprio perfil.
5. Dashboard Streamlit: assina os três tópicos de oportunidade e mostra os últimos alertas em tempo real.

Fluxo principal:

```text
Finnhub WebSocket
  -> ingester
  -> raw-market-events
  -> Flink CEP
  -> opportunities-conservador | opportunities-moderado | opportunities-arrojado
  -> notifiers + dashboard
```

## 3. Padrões CEP implementados

PriceBreakout, perfil arrojado: detecta quando um ativo sobe mais de 2% entre dois eventos consecutivos do mesmo símbolo em até 5 minutos.

HighVolume, perfil moderado: detecta dois eventos consecutivos com volume acima de 10000 em até 3 minutos, indicando volume elevado sustentado.

StablePrice, perfil conservador: detecta três eventos consecutivos em que cada variação relativa de preço fica abaixo de 0,5% em até 10 minutos.

## 4. Comparação de abordagens

| Critério | `naive_server.py` | Middleware-centric com Pulsar + Flink CEP |
|---|---|---|
| Estado temporal | Dicionário em memória no servidor | Estado gerenciado pelo Flink |
| Roteamento | Código Python centralizado | Tópicos Pulsar por perfil |
| Escalabilidade | Limitada por um processo | Componentes independentes e escaláveis |
| Falhas | Servidor vira ponto único de falha | Pulsar retém mensagens e Flink recupera estado |
| Acoplamento | Clientes recebem fluxo único e filtram | Clientes assinam apenas o perfil necessário |
| Evolução | Mudar regras exige alterar servidor | Regras ficam isoladas no CEP e assinaturas no Pulsar |

## 5. Pré-requisitos

- Docker
- Docker Compose v2
- Chave gratuita da Finnhub em https://finnhub.io

## 6. Como executar

```bash
git clone <url-do-repositorio>
cd projeto-pulsar-investimentos
cp .env.example .env
```

Edite `.env` e configure:

```bash
FINNHUB_TOKEN=sua_chave_finnhub
```

Suba tudo com:

```bash
docker-compose up --build
```

Aguarde cerca de 2 minutos para Pulsar, Flink, o job CEP e os serviços Python iniciarem.

Acessos úteis:

- Dashboard: http://localhost:8501
- Flink UI: http://localhost:8081
- Pulsar Admin HTTP: http://localhost:8080

Logs dos notifiers:

```bash
docker-compose logs -f notifier-conservador
docker-compose logs -f notifier-moderado
docker-compose logs -f notifier-arrojado
```

## 7. Estrutura de arquivos comentada

```text
docker-compose.yml              Orquestra Pulsar, Flink, ingester, CEP, notifiers, dashboard e comparação naive
.env.example                    Modelo de variáveis de ambiente
ingester/                       Serviço Python que consome Finnhub e publica eventos crus no Pulsar
cep-engine/                     Job Java 11 com Flink CEP e sinks Pulsar
notifier/                       Consumidor Python parametrizado por PERFIL
comparison/                     Implementação naive para comparação acadêmica
frontend/                       Dashboard Streamlit em tempo real
```

## 8. Referências

- Finnhub WebSocket API: https://finnhub.io/docs/api/websocket-trades
- Apache Pulsar: https://pulsar.apache.org
- Apache Flink CEP: https://nightlies.apache.org/flink/flink-docs-release-1.18/docs/libs/cep/
- Apache Flink Pulsar Connector 1.18: https://nightlies.apache.org/flink/flink-docs-release-1.18/docs/connectors/datastream/pulsar/

## Observação sobre extensibilidade

Adicionar um novo consumidor não exige alterar ingester nem CEP: basta criar uma nova assinatura Pulsar ou uma nova instância de notifier para um tópico existente. Para um novo perfil com novas regras CEP, a mudança fica concentrada no job Flink e na criação do tópico, preservando o desacoplamento dos demais serviços.
