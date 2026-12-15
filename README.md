# Darts Scoreboard

Two-player darts scoreboard (301 / 501 / 701, double out, best-of legs) that syncs live between phones. It installs from the browser as an app.

## How it works
- `server.js` serves `public/` and runs a WebSocket at `/ws`. Each game has a short code (the part after `#` in the link), and every phone in that game gets each score as it's entered.
- Games are kept in the server's memory. Each phone also keeps its own copy, so if the server restarts (Render's free plan sleeps after inactivity), the next phone to reconnect puts the game back.
- `public/manifest.webmanifest` and `public/sw.js` make it installable (Add to Home Screen / Install app).

## Run locally
```
npm install
npm start   # http://localhost:3000
```
