# pulse

Mini app backend para investidores em bolsa americana.

## Funcionalidades iniciais (MVP)

- Criar, editar, listar e remover posições da carteira
- Consultar cotações atuais de ações americanas
- Acompanhar cotações em stream via WebSocket
- Ver resumo da carteira com custo, valor de mercado e PnL

## Como executar

```bash
cd /workspaces/pulse
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=src python -m pulse
```

Para usar `FINNHUB_API_KEY` automaticamente:

1. Copie `.env.example` para `.env`
2. Preencha `FINNHUB_API_KEY=...` no arquivo `.env`

`FINNHUB_API_KEY` é opcional, mas recomendado para melhorar a consistência do campo `dy`.

API disponível em `http://localhost:8000`

Swagger: `http://localhost:8000/docs`

Monitor web: `http://localhost:8000/`

## Endpoints principais

- `GET /health`
- `GET /portfolio/positions`
- `POST /portfolio/positions`
- `PUT /portfolio/positions/{position_id}`
- `DELETE /portfolio/positions/{position_id}`
- `GET /quotes?symbols=AAPL,MSFT`
- `GET /stocks/monitor?symbols=AAPL,MSFT`
- `GET /portfolio/summary`
- `WS /ws/quotes`

## Exemplo de criação de posição

```bash
curl -X POST http://localhost:8000/portfolio/positions \
	-H "Content-Type: application/json" \
	-d '{"symbol":"AAPL", "shares":10, "average_price":175.40}'
```
