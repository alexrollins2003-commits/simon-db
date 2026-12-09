const GameEvent = {
  System: 'system',
  End: 'gameEnd',
  Start: 'gameStart',
};

class EventMessage {
  constructor(from, type, value) {
    this.from = from;
    this.type = type;
    this.value = value;
  }
}

class GameEventNotifier {
  handlers = [];
  pendingEvents = [];
  socket = null;

  connect() {
    if (this.socket && (
      this.socket.readyState === WebSocket.OPEN
      || this.socket.readyState === WebSocket.CONNECTING
    )) {
      return;
    }

    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const socket = new WebSocket(`${protocol}//${window.location.host}/ws`);
    this.socket = socket;

    socket.addEventListener('open', () => {
      if (this.socket !== socket) return;
      while (this.pendingEvents.length > 0 && socket.readyState === WebSocket.OPEN) {
        socket.send(this.pendingEvents.shift());
      }
    });

    socket.addEventListener('message', (message) => {
      if (this.socket !== socket) return;
      let event;
      try {
        event = JSON.parse(message.data);
      } catch (error) {
        console.error(`Unable to parse WebSocket game event: ${error.message}`);
        return;
      }

      if (!event || typeof event.from !== 'string' || !Object.values(GameEvent).includes(event.type)) {
        console.error('Received an invalid WebSocket game event');
        return;
      }

      this.receiveEvent(event);
    });

    socket.addEventListener('error', (error) => {
      if (this.socket === socket) {
        console.error('WebSocket game notifications encountered a connection error', error);
      }
    });
  }

  disconnect() {
    this.pendingEvents = [];
    if (this.socket) {
      this.socket.close();
      this.socket = null;
    }
  }

  broadcastEvent(from, type, value) {
    const event = new EventMessage(from, type, value);
    if (!this.socket || (
      this.socket.readyState === WebSocket.CLOSING
      || this.socket.readyState === WebSocket.CLOSED
    )) {
      console.error('Cannot send a game notification while WebSocket is disconnected');
      return;
    }

    const message = JSON.stringify(event);
    if (this.socket.readyState === WebSocket.OPEN) {
      this.socket.send(message);
    } else if (this.socket.readyState === WebSocket.CONNECTING) {
      this.pendingEvents.push(message);
    }
  }

  addHandler(handler) {
    if (!this.handlers.includes(handler)) {
      this.handlers.push(handler);
    }
  }

  removeHandler(handler) {
    this.handlers = this.handlers.filter((registeredHandler) => registeredHandler !== handler);
  }

  receiveEvent(event) {
    this.handlers.forEach((handler) => handler(event));
  }
}

const GameNotifier = new GameEventNotifier();
export { GameEvent, GameNotifier };
