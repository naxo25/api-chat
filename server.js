import express from 'express';
import { createServer } from 'http';
import { WebSocketServer } from 'ws';
import cors from 'cors';

const app = express();

// Configuración de CORS más específica
app.use(cors({
  origin: process.env.NODE_ENV === 'production' 
    ? ['https://tu-frontend-url.vercel.app'] // Cambia por tu URL real
    : ['http://localhost:3000', 'http://localhost:3001'],
  credentials: true
}));

const server = createServer(app);
const wss = new WebSocketServer({ 
  server,
  clientTracking: true,
  perMessageDeflate: false
});

let history = [];
let connectedClients = 0;

// Función para limpiar clientes desconectados
const cleanupClients = () => {
  connectedClients = 0;
  wss.clients.forEach(client => {
    if (client.readyState === 1) { // WebSocket.OPEN
      connectedClients++;
    }
  });
};

wss.on('connection', (ws, req) => {
  connectedClients++;
  console.log(`Cliente conectado. Total: ${connectedClients}`);
  console.log(`IP del cliente: ${req.socket.remoteAddress}`);

  // Enviar historial al nuevo cliente
  try {
    ws.send(JSON.stringify({ 
      type: 'history', 
      data: history 
    }));
  } catch (error) {
    console.error('Error enviando historial:', error);
  }

  // Configurar heartbeat para mantener conexión viva
  ws.isAlive = true;
  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (data) => {
    try {
      const messageStr = data.toString();
      const parsed = JSON.parse(messageStr);

      // Validar estructura del mensaje
      if (parsed.type === 'reaction') {
        if (typeof parsed.index !== 'number' || parsed.index < 0) {
          console.error('Índice de reacción inválido');
          return;
        }

        // Enviar reacción a todos los clientes
        wss.clients.forEach(client => {
          if (client.readyState === 1) { // WebSocket.OPEN
            try {
              client.send(JSON.stringify(parsed));
            } catch (error) {
              console.error('Error enviando reacción:', error);
            }
          }
        });
        return;
      }

      // Validar mensaje normal
      if (!parsed.name || !parsed.text) {
        console.error('Mensaje inválido: falta name o text');
        return;
      }

      // Sanitizar mensaje
      const sanitizedMessage = {
        name: parsed.name.substring(0, 50), // Limitar longitud del nombre
        text: parsed.text.substring(0, 500), // Limitar longitud del mensaje
        timestamp: new Date().toISOString()
      };

      // Guardar en historial
      history.push(JSON.stringify(sanitizedMessage));
      
      // Mantener solo los últimos 200 mensajes
      if (history.length > 200) {
        history.shift();
      }

      // Reenviar a todos los clientes excepto el emisor
      wss.clients.forEach(client => {
        if (client !== ws && client.readyState === 1) { // WebSocket.OPEN
          try {
            client.send(JSON.stringify(sanitizedMessage));
          } catch (error) {
            console.error('Error reenviando mensaje:', error);
          }
        }
      });

    } catch (error) {
      console.error('Error procesando mensaje:', error);
      // Opcional: enviar error al cliente
      try {
        ws.send(JSON.stringify({
          type: 'error',
          message: 'Mensaje inválido'
        }));
      } catch (sendError) {
        console.error('Error enviando mensaje de error:', sendError);
      }
    }
  });

  ws.on('close', (code, reason) => {
    connectedClients--;
    console.log(`Cliente desconectado. Código: ${code}, Razón: ${reason}. Total: ${connectedClients}`);
  });

  ws.on('error', (error) => {
    console.error('Error de WebSocket:', error);
  });
});

// Heartbeat para detectar conexiones muertas
const heartbeatInterval = setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) {
      ws.terminate();
      return;
    }
    
    ws.isAlive = false;
    try {
      ws.ping();
    } catch (error) {
      console.error('Error enviando ping:', error);
    }
  });
  
  cleanupClients();
}, 30000); // Cada 30 segundos

// Limpiar intervalo al cerrar servidor
wss.on('close', () => {
  clearInterval(heartbeatInterval);
});

// Rutas HTTP
app.get('/', (req, res) => {
  res.json({
    message: 'Servidor de chat en tiempo real con WebSockets',
    status: 'activo',
    clientes_conectados: connectedClients,
    mensajes_en_historial: history.length
  });
});

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    uptime: process.uptime(),
    timestamp: new Date().toISOString(),
    clients: connectedClients
  });
});

app.get('/stats', (req, res) => {
  res.json({
    connected_clients: connectedClients,
    history_length: history.length,
    server_uptime: process.uptime()
  });
});

// Manejo de errores del servidor
server.on('error', (error) => {
  console.error('Error del servidor:', error);
});

// Configuración del puerto
const PORT = process.env.PORT || 3000;

server.listen(PORT, '0.0.0.0', () => {
  console.log(`🚀 Servidor ejecutándose en puerto ${PORT}`);
  console.log(`📡 WebSocket disponible en ws://localhost:${PORT}`);
  console.log(`🌐 HTTP disponible en http://localhost:${PORT}`);
});

// Manejo graceful de cierre
process.on('SIGTERM', () => {
  console.log('Cerrando servidor...');
  server.close(() => {
    console.log('Servidor cerrado');
    process.exit(0);
  });
});

process.on('SIGINT', () => {
  console.log('Cerrando servidor...');
  server.close(() => {
    console.log('Servidor cerrado');
    process.exit(0);
  });
});