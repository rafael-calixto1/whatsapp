import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import wwjs from 'whatsapp-web.js';
const { Client, LocalAuth, MessageMedia } = wwjs;
import qrcode from 'qrcode';
import axios from 'axios';
import cors from 'cors';
import dotenv from 'dotenv';
import path from 'path';
import { fileURLToPath } from 'url';

dotenv.config();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer, {
  cors: { origin: '*', methods: ['GET', 'POST'] }
});

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, '../public')));

const PORT = process.env.PORT || 4000;
const RASA_URL = process.env.RASA_URL || 'http://localhost:5005/webhooks/rest/webhook';

const CHROME_PATH = '/home/rafael/.cache/puppeteer/chrome/linux-121.0.6167.85/chrome-linux64/chrome';

type BotStatus = 'disconnected' | 'scanning' | 'connected';
let botStatus: BotStatus = 'disconnected';
let botClient: Client | null = null;
let qrCodeBase64: string | null = null;

// Keeps the last fetched message objects so media can be downloaded on demand.
const messageCache = new Map<string, any>();

function createClient(): Client {
  return new Client({
    authStrategy: new LocalAuth({ clientId: 'restaurant-bot', dataPath: '../tokens' }),
    puppeteer: {
      headless: true,
      executablePath: CHROME_PATH,
      args: [
        '--no-sandbox',
        '--disable-setuid-sandbox',
        '--disable-dev-shm-usage',
        '--disable-extensions',
        '--disable-gpu',
        '--disable-software-rasterizer',
      ],
    },
  });
}

async function emitChats() {
  if (!botClient) return;
  try {
    const chats = await botClient.getChats();
    const payload = chats.slice(0, 50).map((c: any) => ({
      id: c.id._serialized,
      name: c.name || c.id.user,
      lastMessage: c.lastMessage?.body ?? '',
      timestamp: c.lastMessage?.timestamp ?? 0,
      unreadCount: c.unreadCount,
      isGroup: c.isGroup,
    }));
    io.emit('chats', payload);
  } catch (err) {
    console.error('Failed to fetch chats:', err);
  }
}

async function startBot() {
  console.log('Starting bot...');
  botStatus = 'scanning';
  io.emit('status', { status: botStatus });

  const client = createClient();
  botClient = client;

  client.on('qr', async (qr) => {
    console.log('QR Code received, generating image...');
    try {
      qrCodeBase64 = await qrcode.toDataURL(qr);
      io.emit('qr', { qr: qrCodeBase64 });
    } catch (err) {
      console.error('Failed to generate QR image:', err);
    }
  });

  client.on('authenticated', () => {
    console.log('Authenticated!');
  });

  client.on('ready', async () => {
    console.log('Client is ready!');
    botStatus = 'connected';
    qrCodeBase64 = null;
    io.emit('status', { status: botStatus });
    await emitChats();
  });

  client.on('auth_failure', (msg) => {
    console.error('Auth failure:', msg);
    botStatus = 'disconnected';
    botClient = null;
    io.emit('status', { status: botStatus });
  });

  client.on('disconnected', (reason) => {
    console.log('Client disconnected:', reason);
    botStatus = 'disconnected';
    botClient = null;
    qrCodeBase64 = null;
    io.emit('status', { status: botStatus });
  });

  client.on('message', async (message: any) => {
    await emitChats();
    if (!message.isGroupMsg) {
      console.log('Message received:', message.body);
      try {
        const response = await axios.post(RASA_URL, {
          sender: message.from,
          message: message.body,
        });
        for (const res of response.data) {
          if (res.text) await client.sendMessage(message.from, res.text);
          if (res.image) await client.sendMessage(message.from, res.image);
        }
      } catch (error: any) {
        const isConnectionError = error?.code === 'ECONNREFUSED' || error?.code === 'ENOTFOUND';
        if (isConnectionError) {
          console.warn('Rasa unavailable, message not forwarded:', message.body);
        } else {
          console.error('Error calling Rasa:', error);
          await client.sendMessage(message.from, 'Desculpe, estou tendo problemas para processar sua mensagem agora.');
        }
      }
    }
  });

  try {
    await client.initialize();
  } catch (error) {
    console.error('Error initializing client:', error);
    botStatus = 'disconnected';
    botClient = null;
    io.emit('status', { status: botStatus });
  }
}

io.on('connection', (socket) => {
  console.log(`Client connected: ${socket.id}`);
  socket.emit('status', { status: botStatus });
  if (qrCodeBase64) socket.emit('qr', { qr: qrCodeBase64 });
  if (botStatus === 'connected') emitChats();

  socket.on('start', () => {
    console.log(`Received 'start' from ${socket.id}. Status: ${botStatus}`);
    if (botStatus === 'disconnected') {
      startBot();
    }
  });

  socket.on('get-chats', async () => {
    await emitChats();
  });

  socket.on('send-message', async ({ chatId, message }: { chatId: string; message: string }) => {
    if (!botClient || !message.trim()) return;
    try {
      await botClient.sendMessage(chatId, message.trim());
      socket.emit('message-sent', { chatId, ok: true });
    } catch (err) {
      console.error('Failed to send message:', err);
      socket.emit('message-sent', { chatId, ok: false });
    }
  });

  socket.on('send-media', async ({ chatId, base64, mimetype, filename }: { chatId: string; base64: string; mimetype: string; filename?: string }) => {
    if (!botClient) return;
    try {
      const media = new MessageMedia(mimetype, base64, filename ?? null);
      await botClient.sendMessage(chatId, media);
      socket.emit('message-sent', { chatId, ok: true });
    } catch (err) {
      console.error('Failed to send media:', err);
      socket.emit('message-sent', { chatId, ok: false });
    }
  });

  socket.on('get-messages', async ({ chatId, limit }: { chatId: string; limit?: number }) => {
    if (!botClient) return;
    try {
      const chat = await botClient.getChatById(chatId);
      const messages = await chat.fetchMessages({ limit: limit ?? 50 });
      messages.forEach((m: any) => messageCache.set(m.id._serialized, m));
      const payload = messages.map((m: any) => ({
        id: m.id._serialized,
        body: m.body,
        fromMe: m.fromMe,
        timestamp: m.timestamp,
        type: m.type,
        hasMedia: m.hasMedia,
        author: m.author ?? null,
      }));
      socket.emit('messages', { chatId, messages: payload });
    } catch (err) {
      console.error('Failed to fetch messages:', err);
      socket.emit('messages', { chatId, messages: [] });
    }
  });

  socket.on('get-media', async ({ messageId }: { messageId: string }) => {
    const msg = messageCache.get(messageId);
    if (!msg?.hasMedia) {
      socket.emit('media', { messageId, data: null });
      return;
    }
    try {
      const media = await msg.downloadMedia();
      socket.emit('media', { messageId, mimetype: media.mimetype, data: media.data });
    } catch (err) {
      console.error('Failed to download media:', err);
      socket.emit('media', { messageId, data: null });
    }
  });

  socket.on('logout', async () => {
    if (botClient) {
      await botClient.logout();
      botClient = null;
      botStatus = 'disconnected';
      qrCodeBase64 = null;
      io.emit('status', { status: botStatus });
    }
  });
});

httpServer.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
