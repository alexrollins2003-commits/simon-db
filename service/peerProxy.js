const { WebSocket, WebSocketServer } = require('ws');

const authCookieName = 'token';
const allowedOrigins = new Set([
  'http://localhost:5173',
  'http://127.0.0.1:5173',
  'https://simon.cs260.click',
]);

function getAuthToken(request) {
  const cookies = request.headers.cookie;
  if (typeof cookies !== 'string') return null;

  const authCookie = cookies
    .split(';')
    .map((cookie) => cookie.trim())
    .find((cookie) => cookie.startsWith(`${authCookieName}=`));
  return authCookie ? authCookie.slice(authCookieName.length + 1) : null;
}

function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isGameMessage(message) {
  if (!isRecord(message) || !isRecord(message.value)) return false;
  if (message.type === 'gameStart') return true;
  return message.type === 'gameEnd'
    && Number.isSafeInteger(message.value.score)
    && message.value.score >= 0
    && typeof message.value.date === 'string'
    && message.value.date.length <= 40;
}

function rejectUpgrade(socket, statusCode, statusText) {
  socket.write(`HTTP/1.1 ${statusCode} ${statusText}\r\nConnection: close\r\n\r\n`);
  socket.destroy();
}

class PeerProxy {
  constructor(httpServer, authenticate) {
    this.authenticate = authenticate;
    this.webSocketServer = new WebSocketServer({ noServer: true, maxPayload: 4096 });

    this.webSocketServer.on('connection', (socket) => {
      socket.isAlive = true;
      socket.on('pong', () => {
        socket.isAlive = true;
      });
      socket.on('message', (message) => this.handleMessage(socket, message));
      socket.on('error', (error) => {
        console.error(`WebSocket client error: ${error.message}`);
      });
    });

    this.webSocketServer.on('error', (error) => {
      console.error(`WebSocket server error: ${error.message}`);
    });

    this.webSocketServer.on('close', () => {
      clearInterval(this.pingInterval);
    });

    this.pingInterval = setInterval(() => {
      for (const socket of this.webSocketServer.clients) {
        if (!socket.isAlive) {
          socket.terminate();
          continue;
        }

        socket.isAlive = false;
        socket.ping();
      }
    }, 30000);
    this.pingInterval.unref();

    httpServer.on('upgrade', (request, socket, head) => {
      this.handleUpgrade(request, socket, head).catch((error) => {
        console.error(`WebSocket upgrade failed: ${error.message}`);
        rejectUpgrade(socket, 500, 'Internal Server Error');
      });
    });
  }

  async handleUpgrade(request, socket, head) {
    const requestUrl = new URL(request.url, 'http://localhost');
    if (requestUrl.pathname !== '/ws') {
      rejectUpgrade(socket, 404, 'Not Found');
      return;
    }

    if (!allowedOrigins.has(request.headers.origin)) {
      rejectUpgrade(socket, 403, 'Forbidden');
      return;
    }

    const token = getAuthToken(request);
    const user = token ? await this.authenticate(token) : null;
    if (!user) {
      rejectUpgrade(socket, 401, 'Unauthorized');
      return;
    }

    this.webSocketServer.handleUpgrade(request, socket, head, (webSocket) => {
      webSocket.user = user;
      this.webSocketServer.emit('connection', webSocket, request);
    });
  }

  handleMessage(socket, rawMessage) {
    let message;
    try {
      message = JSON.parse(rawMessage.toString());
    } catch (error) {
      console.error(`Invalid WebSocket message JSON: ${error.message}`);
      socket.close(1007, 'Invalid JSON');
      return;
    }

    if (!isGameMessage(message)) {
      console.warn('Rejected invalid WebSocket game event');
      socket.close(1008, 'Invalid game event');
      return;
    }

    const value = message.type === 'gameStart'
      ? {}
      : { score: message.value.score, date: message.value.date };
    this.broadcast({
      from: socket.user.email,
      type: message.type,
      value,
    });
  }

  broadcast(message) {
    const serializedMessage = JSON.stringify(message);
    for (const client of this.webSocketServer.clients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(serializedMessage, (error) => {
          if (error) console.error(`Unable to send WebSocket message: ${error.message}`);
        });
      }
    }
  }
}

module.exports = PeerProxy;
