import { WebSocketServer } from 'ws';
import { createClient } from 'redis';

const WS_PORT = process.env.PORT || 8081;
const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';

const subscriber = createClient({url: REDIS_URL});
const publisher = subscriber.duplicate(); // Create a separate client for publishing



// Handle Redis connection errors
subscriber.on('error', err => console.error('Redis Subscriber Error:', err));
publisher.on('error', err => console.error('Redis Publisher Error:', err));

let wss;
// A mapping to store WebSocket connections by username.
// IMPORTANT: This simple map can only handle ONE connection per username.
// For multiple connections per user, you'd need a Set or Array for each username.
const users = new Map(); 
(async () => {
// Ensure Redis clients are connected before starting WebSocket server
    try {
        //Await the connection
        await subscriber.connect();
        await publisher.connect();
        wss = new WebSocketServer({ port: WS_PORT });

        subscriber.subscribe('chat_messages', (messageString, channel) => {
            const message = JSON.parse(messageString); // Parse the message to check sender username
            if (channel === 'chat_messages') {
                wss.clients.forEach(client => {
                    console.log(`Client :::  ${JSON.stringify(client)}`);
                    // Send message to all clients EXCEPT the sender (identified by username)
                    // Ensure client.username exists before comparing
                    if (client.readyState === WebSocket.OPEN && client.username && client.username !== message.senderUsername) {
                        client.send(messageString); 
                    }
                });
            }
        });

        // When a message is received from Redis, broadcast it to connected clients on this server
        subscriber.on('message', (channel, messageString) => {
            if (channel === 'chat_messages') {
                const message = JSON.parse(messageString); // Parse the message to check sender username

                wss.clients.forEach(client => {
                    console.log(`client ::  ${JSON.stringify(client)}`);
                    // Send message to all connected WebSocket clients (including the sender, for confirmation)
                    // The client.html will now handle displaying the sender's own messages.
                    if (client.readyState === WebSocket.OPEN && client.username !== message.senderUsername) {
                        client.send(messageString); 
                    }
                });
             }
        });


        wss.on('connection', ws => {
            console.log(`Client connected to server on port ${WS_PORT}`);

            // Initially, the username is unknown
            ws.username = null;

            ws.on('message', message => {

                const parsedMessage = JSON.parse(message);

                // Handle the initial "registration" message
                if (parsedMessage.type === 'register-username') {
                    const username = parsedMessage.username;
                    if (username && typeof username === 'string' && username.length > 0) { // Basic validation
                        // Check for existing connection with this username (if enforcing one connection per user)
                        if (users.has(username)) {
                            ws.send(JSON.stringify({ type: 'error', text: 'Username already in use or active.' }));
                            // Optionally close the new connection
                            ws.close(); 
                            return;
                        }

                        ws.username = username;
                        users.set(username, ws); // Store the connection
                        console.log(`Client registered with username: ${username} on server ${WS_PORT}`);
                        ws.send(JSON.stringify({ type: 'registration-success', username: username }));

                        // Broadcast that a new user joined (optional)
                        publisher.publish('chat_messages', JSON.stringify({ type: 'system-message', text: `${username} has joined.` }));
                    } else {
                        ws.send(JSON.stringify({ type: 'error', text: 'Invalid username provided.' }));
                        ws.close();
                    }
                    return; // Prevent further processing for registration message
                }

                // Process regular chat messages only if the user is registered
                if (ws.username) {
                    console.log(`Received message on server ${WS_PORT} from client ${ws.username}: ${parsedMessage.text}`);
                    
                    parsedMessage.senderUsername = ws.username; 
                    const messageWithSenderUsername = JSON.stringify(parsedMessage);
                    console.log(`messageWithSenderUsername :: ${messageWithSenderUsername}`);

                    publisher.publish('chat_messages', messageWithSenderUsername); 
                } else {
                    ws.send(JSON.stringify({ type: 'error', text: 'Please register a username first.' }));
                }

            });


            ws.on('close', () => {
                // console.log(`Client disconnected from server on port ${WS_PORT}`);
                // subscriber.unsubscribe('chat_messages');

                if (ws.username) {
                    console.log(`Client ${ws.username} disconnected from server on port ${WS_PORT}`);
                    users.delete(ws.username); // Remove from the map on disconnect
                    publisher.publish('chat_messages', JSON.stringify({ type: 'system-message', text: `${ws.username} has left.` }));
                } else {
                    console.log(`Unregistered client disconnected from server on port ${WS_PORT}`);
                }
                subscriber.unsubscribe('chat_messages');
            });


            ws.on('error', error => {
                console.error(`WebSocket Error on server ${WS_PORT}:`, error);
            });

        });
        
        console.log(`WebSocket server running on port ${WS_PORT}`);

    } catch (error) {
        console.log(`Errror:  ${error}`);
    }

})();