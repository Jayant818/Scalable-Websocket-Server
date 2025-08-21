import { createClient } from "redis";
import WebSocket, { WebSocketServer } from "ws";

enum MESSEGE_TYPES {
  IDENTIFY = "identify",
  SUBSCRIBE = "subscribe",
  UNSUBSCRIBE = "unsubscribe",
  SEND_ROOM = "sendToRoom",
}

async function main() {
  const wss = new WebSocketServer({ port: 8081 });

  console.log("WebSocket server started on port 8081");

  const users = new Map<string, WebSocket>();

  // reverse mapping of socket to userId to get the userId on Close
  const socketToUserId = new Map<WebSocket, string>();

  const rooms = new Map<string, string[]>();

  // Through a single client we can't publish and subscribe to the same channel
  const subscribeClient = createClient();
  const publishClient = createClient();

  await subscribeClient.connect();
  await publishClient.connect();

  setInterval(() => {
    console.log(users);
    console.log(rooms);
  }, 5000);

  wss.on("connection", (userSocket) => {
    console.log("A user connected");

    userSocket.on("error", (message) => {
      console.error(`WebSocket error: ${message}`);
    });
    // This is for no use as this will never be called this is meant for the client side
    userSocket.on("open", (data: any) => {
      //   users.set(data.userId, userSocket);
      console.log("User Data", data);
    });

    userSocket.on("message", (message) => {
      // 1. Convert the Buffer to a string
      const receivedMessage = message.toString("utf8");
      const data = JSON.parse(receivedMessage);

      if (data.type === MESSEGE_TYPES.IDENTIFY && data.userId) {
        users.set(data.userId, userSocket);
        socketToUserId.set(userSocket, data.userId);
      } else if (
        data.type === MESSEGE_TYPES.SUBSCRIBE &&
        data.roomId &&
        data.userId
      ) {
        // Check if the server already subscribed to the room or not , by checking that from all the connected clients there is someone who is also subscribed to this room or not
        const isAlreadSubscribed = rooms.get(data.roomId);
        if (!isAlreadSubscribed) {
          subscribeClient.subscribe(data.roomId, (message) => {
            // now we get the message now we have to send the message to all the users in the room

            const parsedMessage = JSON.parse(message);

            if (parsedMessage?.type === "send") {
              const userIds = rooms.get(data.roomId);
              if (!userIds) {
                console.log(" No User is subscribed to this room");
              }
              userIds?.forEach((userId) => {
                // get the user Socket
                const userSocket = users.get(userId);
                userSocket?.send(parsedMessage.message);
              });
            }
          });
        }

        rooms.set(data.roomId, [
          ...(rooms.get(data.roomId) || []),
          data.userId,
        ]);
      } else if (data.type === MESSEGE_TYPES.SEND_ROOM && data.roomId) {
        //   Publish the message to the pubsub

        publishClient?.publish(
          data.roomId,
          JSON.stringify({
            type: "send",
            message: data.message,
          })
        );
      } else if (data.type === MESSEGE_TYPES.UNSUBSCRIBE && data.userId) {
        users.delete(data.userId);
        //   If we have to remove the user from multiple rooms it will be time consuming so we have to do something to make some optimization one such thing that I can think of
        // is we keep rooms at 2 places one that keep track of OPen rooms and it will be a array/set only and other is a
        // complex data structure that stores userData and it would look something like this
        // {
        //   "userId":{
        //     "rooms": ["room1", "room2"],
        //     "socket": userSocket
        //   }
        // But then we will take time in sending all the members of the Room?

        rooms.forEach((userIds, roomId) => {
          if (userIds.includes(data.userId)) {
            rooms.set(
              roomId,
              userIds.filter((id) => id !== data.userId)
            );
          }
        });

        // Also unsubscribe from the Pubsub if no one has the room
        if (rooms.get(data.roomId)?.length === 0) {
          subscribeClient.unsubscribe(data.roomId);
          console.log(`Unsubscribed from room: ${data.roomId}`);
        }
      }
      console.log(`Received: ${receivedMessage}`);

      // 2. Send the response back
      //   userSocket.send(`Got this message: ${receivedMessage}`);

      //   Sending the message to all other connected users
      //   wss.clients.forEach((client) => {
      //     if (client.readyState === client.OPEN && client !== userSocket) {
      //       client.send(`User says: ${receivedMessage}`);
      //     }
      //   });
    });

    userSocket.on("close", () => {
      // user disconnected remove the user from the room.
      const userId = socketToUserId.get(userSocket);
      if (!userId) {
        console.log("User disconnected but userId not found");
        return;
      }
      users.delete(userId);
      socketToUserId.delete(userSocket);

      rooms.forEach((userIds, roomId) => {
        if (userIds.includes(userId)) {
          const updatedUserIds = userIds.filter((id) => id !== userId);

          if (updatedUserIds.length === 0) {
            rooms.delete(roomId);
            subscribeClient.unsubscribe(roomId);
            console.log(`Unsubscribed from room: ${roomId}`);
          } else {
            rooms.set(roomId, updatedUserIds);
          }
        }
      });
    });
  });
}

main();
