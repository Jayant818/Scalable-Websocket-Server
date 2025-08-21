import { createClient } from "redis";
import WebSocket, { WebSocketServer } from "ws";

enum MESSEGE_TYPES {
  IDENTIFY = "identify",
  SUBSCRIBE = "subscribe",
  UNSUBSCRIBE = "unsubscribe",
  SEND_ROOM = "sendToRoom",
}

async function main() {
  const wss = new WebSocketServer({ port: 8080 });

  console.log("WebSocket server started on port 8080");

  const users = new Map<string, WebSocket>();

  const rooms = new Map<string, string[]>();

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
      } else if (
        data.type === MESSEGE_TYPES.SUBSCRIBE &&
        data.roomId &&
        data.userId
      ) {
        rooms.set(data.roomId, [
          ...(rooms.get(data.roomId) || []),
          data.userId,
        ]);
      } else if (data.type === MESSEGE_TYPES.SEND_ROOM && data.roomId) {
        //   Get all the userSocket Subscribed to that room
        const userIds = rooms.get(data.roomId);

        if (!userIds) {
          console.log(" No User is subscribed to this room");
        }

        userIds?.forEach((userId) => {
          // get the user Socket
          const userSocket = users.get(userId);

          userSocket?.send(data.message);
        });
      } else if (
        data.type === MESSEGE_TYPES.UNSUBSCRIBE &&
        data.roomId &&
        data.userId
      ) {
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
          if (data.userId in userIds) {
            rooms.set(
              roomId,
              userIds.filter((id) => id !== data.userId)
            );
          }
        });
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
    });
  });
}

main();
