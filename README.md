# Veloce GP – serveur multijoueur

Serveur WebSocket (Express + ws) du jeu Veloce GP, à héberger sur Render.

- Démarrage : `npm install` puis `npm start`
- Variables : `PORT` (fourni par Render), `ALLOWED_ORIGINS` (origines autorisées, séparées par des virgules), `API_ONLY=true`, `NODE_ENV=production`
- Santé : `GET /health`
- WebSocket : `/ws`
