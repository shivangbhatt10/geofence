// server.js - Enhanced version with all features
const express = require('express');
const path = require('path');
const fs = require('fs').promises;
const http = require('http');
const turf = require('@turf/turf'); // npm install @turf/turf
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

const PORT = process.env.PORT || 3000;
const ZONES_FILE = path.join(__dirname, 'zones.json');
const USERS_FILE = path.join(__dirname, 'users.json');
const ALERTS_FILE = path.join(__dirname, 'alerts.json');

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// --- Data persistence helpers ---
async function readFile(filePath, defaultValue = []) {
  try {
    const data = await fs.readFile(filePath, 'utf8');
    return JSON.parse(data);
  } catch (error) {
    return defaultValue;
  }
}

async function writeFile(filePath, data) {
  await fs.writeFile(filePath, JSON.stringify(data, null, 2), 'utf8');
}

async function readZones() {
  return await readFile(ZONES_FILE, []);
}

async function saveZone(zone) {
  const zones = await readZones();
  const existingIndex = zones.findIndex(z => z.id === zone.id);
  if (existingIndex !== -1) {
    zones[existingIndex] = zone;
  } else {
    zones.push(zone);
  }
  await writeFile(ZONES_FILE, zones);
  return zone;
}

async function deleteZone(zoneId) {
  const zones = await readZones();
  const filteredZones = zones.filter(z => z.id !== zoneId);
  await writeFile(ZONES_FILE, filteredZones);
}

async function readUsers() {
  return await readFile(USERS_FILE, []);
}

async function saveUser(user) {
  const users = await readUsers();
  const existingIndex = users.findIndex(u => u.id === user.id);
  if (existingIndex !== -1) {
    users[existingIndex] = { ...users[existingIndex], ...user };
  } else {
    users.push(user);
  }
  await writeFile(USERS_FILE, users);
  return user;
}

async function readAlerts() {
  return await readFile(ALERTS_FILE, []);
}

async function saveAlert(alert) {
  const alerts = await readAlerts();
  alert.id = alert.id || Date.now().toString();
  alert.timestamp = alert.timestamp || new Date().toISOString();
  alerts.push(alert);
  // Keep only last 1000 alerts
  if (alerts.length > 1000) {
    alerts.splice(0, alerts.length - 1000);
  }
  await writeFile(ALERTS_FILE, alerts);
  return alert;
}

// --- REST API Endpoints ---

// Zones management (with backward compatibility)
app.get('/api/zones', async (req, res) => {
  try {
    const zones = await readZones();
    res.json(zones);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Legacy endpoint for backward compatibility
app.get('/api/restricted-zones', async (req, res) => {
  try {
    const zones = await readZones();
    res.json(zones);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post('/api/zones', async (req, res) => {
  try {
    const zone = req.body;
    if (!zone || !zone.geojson || !zone.name || !zone.type) {
      return res.status(400).json({ error: 'Missing required fields: name, type, geojson' });
    }
    
    zone.id = zone.id || Date.now().toString();
    zone.createdAt = zone.createdAt || new Date().toISOString();
    
    const savedZone = await saveZone(zone);
    
    // Broadcast zone update to all connected clients
    io.emit('zone-updated', { action: 'created', zone: savedZone });
    
    res.status(201).json(savedZone);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.put('/api/zones/:id', async (req, res) => {
  try {
    const zoneId = req.params.id;
    const updates = req.body;
    updates.id = zoneId;
    updates.updatedAt = new Date().toISOString();
    
    const updatedZone = await saveZone(updates);
    
    // Broadcast zone update
    io.emit('zone-updated', { action: 'updated', zone: updatedZone });
    
    res.json(updatedZone);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.delete('/api/zones/:id', async (req, res) => {
  try {
    const zoneId = req.params.id;
    await deleteZone(zoneId);
    
    // Broadcast zone deletion
    io.emit('zone-updated', { action: 'deleted', zoneId });
    
    res.status(204).send();
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Users management
app.get('/api/users', async (req, res) => {
  try {
    const users = await readUsers();
    res.json(users);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Alerts management
app.get('/api/alerts', async (req, res) => {
  try {
    const alerts = await readAlerts();
    res.json(alerts);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post('/api/alerts/broadcast', async (req, res) => {
  try {
    const { message, type, targetUsers } = req.body;
    if (!message) {
      return res.status(400).json({ error: 'Message is required' });
    }
    
    const alert = {
      id: Date.now().toString(),
      message,
      type: type || 'info',
      targetUsers: targetUsers || 'all',
      timestamp: new Date().toISOString(),
      fromAdmin: true
    };
    
    await saveAlert(alert);
    
    // Broadcast to target users
    if (targetUsers === 'all') {
      io.emit('admin-broadcast', alert);
    } else if (Array.isArray(targetUsers)) {
      targetUsers.forEach(userId => {
        io.to(`user_${userId}`).emit('admin-broadcast', alert);
      });
    }
    
    res.status(201).json(alert);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// --- Socket.io Real-time Communication ---
const connectedUsers = new Map(); // socketId -> userInfo
const userLocations = new Map(); // userId -> latest location
const userZoneState = new Map(); // userId -> Set(zoneId)

io.on('connection', (socket) => {
  console.log('Socket connected:', socket.id);

  // User registration
  socket.on('register', async (data) => {
    try {
      if (!data || !data.userId) {
        socket.emit('error', { message: 'Invalid registration data' });
        return;
      }

      const userInfo = {
        id: data.userId,
        name: data.name || `User ${data.userId}`,
        role: data.role || 'user',
        socketId: socket.id,
        connectedAt: new Date().toISOString()
      };

      // Save user info
      socket.data = userInfo;
      connectedUsers.set(socket.id, userInfo);
      
      // Join appropriate rooms
      socket.join(`user_${data.userId}`);
      if (data.role === 'admin') {
        socket.join('admins');
      }

      // Save to persistent storage
      await saveUser(userInfo);

      // Send current zones to user
      const zones = await readZones();
      socket.emit('zones-data', zones);

      // Notify admins of user connection
      io.to('admins').emit('user-connected', userInfo);

      socket.emit('registration-success', userInfo);
      console.log('User registered:', data.userId, 'Role:', data.role);

    } catch (error) {
      console.error('Registration error:', error);
      socket.emit('error', { message: 'Registration failed' });
    }
  });

  // Location updates
  socket.on('location-update', async (locationData) => {
    try {
      if (!locationData || !locationData.userId || 
          typeof locationData.lat !== 'number' || 
          typeof locationData.lng !== 'number') {
        return;
      }

      const location = {
        ...locationData,
        timestamp: new Date().toISOString(),
        accuracy: locationData.accuracy || 10
      };

      userLocations.set(locationData.userId, location);

      // Check geofence violations
      await checkGeofenceViolations(locationData.userId, location);

      // Broadcast location to admins
      io.to('admins').emit('user-location', location);

      // Update user's last location in storage
      await saveUser({ 
        id: locationData.userId, 
        lastLocation: location,
        lastSeen: new Date().toISOString()
      });

    } catch (error) {
      console.error('Location update error:', error);
    }
  });

  // Admin requests for user locations
  socket.on('request-user-locations', () => {
    if (socket.data?.role !== 'admin') return;
    
    const locations = Array.from(userLocations.values());
    socket.emit('all-user-locations', locations);
  });

  // Friend tracking
  socket.on('track-friend', (friendId) => {
    if (!friendId) return;
    socket.join(`friend_${friendId}`);
    
    // Send friend's current location if available
    const friendLocation = userLocations.get(friendId);
    if (friendLocation) {
      socket.emit('friend-location', friendLocation);
    }
  });

  // Stop tracking friend
  socket.on('stop-tracking-friend', (friendId) => {
    if (!friendId) return;
    socket.leave(`friend_${friendId}`);
  });

  // Handle disconnection
  socket.on('disconnect', () => {
    const userInfo = connectedUsers.get(socket.id);
    if (userInfo) {
      connectedUsers.delete(socket.id);
      io.to('admins').emit('user-disconnected', userInfo);
      console.log('User disconnected:', userInfo.id);
    }
  });
});

// Geofence violation checking
async function checkGeofenceViolations(userId, location) {
  try {
    const point = turf.point([location.lng, location.lat]);
    const zones = await readZones();
    const previousZones = userZoneState.get(userId) || new Set();
    const currentZones = new Set();

    for (const zone of zones) {
      try {
        const isInside = turf.booleanPointInPolygon(point, zone.geojson);
        
        if (isInside) {
          currentZones.add(zone.id);
          
          // Entry detection
          if (!previousZones.has(zone.id)) {
            const alert = {
              type: 'entry',
              userId,
              zone,
              location,
              timestamp: new Date().toISOString(),
              severity: zone.type === 'danger' ? 'high' : 'medium'
            };

            await saveAlert(alert);

            // Notify user
            io.to(`user_${userId}`).emit('zone-alert', alert);
            
            // Notify admins
            io.to('admins').emit('zone-violation', alert);

            console.log(`User ${userId} entered ${zone.type} zone: ${zone.name}`);
          }
        } else {
          // Exit detection
          if (previousZones.has(zone.id)) {
            const alert = {
              type: 'exit',
              userId,
              zone,
              location,
              timestamp: new Date().toISOString(),
              severity: 'low'
            };

            await saveAlert(alert);

            // Notify user
            io.to(`user_${userId}`).emit('zone-alert', alert);
            
            // Notify admins
            io.to('admins').emit('zone-violation', alert);

            console.log(`User ${userId} exited ${zone.type} zone: ${zone.name}`);
          }
        }
      } catch (zoneError) {
        console.warn('Zone check failed for zone:', zone.id, zoneError.message);
      }
    }

    userZoneState.set(userId, currentZones);
  } catch (error) {
    console.error('Geofence check error:', error);
  }
}

// Health check endpoint
app.get('/health', (req, res) => {
  res.json({ 
    status: 'ok', 
    timestamp: new Date().toISOString(),
    connectedUsers: connectedUsers.size,
    zones: 0 // Will be updated with actual count
  });
});

// Serve main pages
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.get('/admin', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'admin.html'));
});

// Start server
server.listen(PORT, () => {
  console.log(`✅ Enhanced Geofencing Server running at http://localhost:${PORT}`);
  console.log(`📱 User interface: http://localhost:${PORT}`);
  console.log(`🛡️  Admin interface: http://localhost:${PORT}/admin`);
});

// Graceful shutdown
process.on('SIGTERM', () => {
  console.log('SIGTERM received, shutting down gracefully');
  server.close(() => {
    console.log('Server closed');
    process.exit(0);
  });
});