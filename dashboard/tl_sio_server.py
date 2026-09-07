""" The Socket Server we configured for future use.
    It works right now, but other things could be significantly updated.
    
    There is a guide to create Socket server here: https://python-socketio.readthedocs.io/en/stable/server.html#class-based-namespaces
    We use Aiohttp which is also partly in the guide https://python-socketio.readthedocs.io/en/stable/server.html#id6

    Apparently, in socketio, the standard way of sending a message is to create a dictionary, so all "data" objects here are dictionaries.
"""
import socketio
from aiohttp import web
from tl_utils.constants import SOCKET_SERVER_PORT, SOCKET_SERVER_NAMESPACE

class TallinnSocketServer(socketio.AsyncNamespace):
    """ The Socket Server class. Will be used by AsyncServer() to create
        a server that has the callbacks we need.
    """

    def __init__(self, namespace):
        super().__init__(namespace)

    def on_connect(self, sid, environ):
        """ This function is called automatically when a socket connects. Not much to do here.
        """
        print(f"Connected: {sid}")

    def on_disconnect(self, sid, reason):
        """ This function is automatically called when a socket disconnects.
            Just added a way to print the reason to see why connection failed.
        """
        print(f"Disconnected: {sid}, {reason}")

    # SENSOR_READING
    async def on_sensor_reading(self, sid, data):
        """ Nothing implemented here, since the reading is processed via the Kafka Consumer process.
            But for future debugging purposes, we can use Socket Server to see exactly what's being sent
            in real-time.
        """
        pass

    async def on_count(self, sid, data):
        """ This method is fired when a sensor tells us through the client
            that they've emitted another message. We just add one to the count of "emitted"

            Arguments:
                data: Dict[str | str] : Just a dictionary with the key "sensor_name", maps to the sensor which sent this.
        """
        if self.dashboard:
            self.dashboard.add_count(data["sensor_name"])

    async def on_sensor_state(self, sid, data):
        """ This method is fired when a sensor tells us through the client
            what their state is. The state might be the same as a previous state.
            We just delegate the logic for that to the dashboard function.

            Arguments:
                data: Dictionary[str, str] - Has keys "sensor_name" and "sensor_state", containing exactly those things.
        """
        if self.dashboard:
            self.dashboard.update_state(data["sensor_name"], data["sensor_state"])

    # This is called by Panel, we can click on a button to say "stop this one"
    async def stop_client(self, socket_id):
        """ Future logic to tell a sensor to stop whenever we tell it to.
            Whenever a sensor reads this stop_call, it can know to stop.
            Not yet implemented, would need us to have the dashboard call it via a button, and attach the sensor_name.
        """
        await self.emit("stop_call", socket_id)

    # Called by Panel server, pauses sensors from sending data.
    async def pause_clients(self):
        """ Function to pause all clients.
            To be implemented, we could use this to tell the sensors to wait while the dashboard is re-forecasting.
            It also could have a button in the Panel Dashboard to pause.
        """
        await self.emit("pause_call")

    # Called by Panel server, allows sensors to resume sending data.
    async def resume_clients(self):
        """ Function to resume all clients.
            To be implemented, we could use this to tell the sensors to resume after the forecaster finished.
            It also could have a button in the Panel Dashboard to resume.
        """
        await self.emit("resume_call")


async def start_socket_server(sio : socketio.AsyncServer):
    """ Function to start the Socket Server

        Arguments:
            sio : socketio.AsyncServer - The AsyncServer instance that has been paired up with our TallinnSocketServer
    """
    print(f"Starting Socket Server '{SOCKET_SERVER_NAMESPACE}'")
    app = web.Application()
    sio.attach(app)
    runner = web.AppRunner(app, handler_cancellation=True)
    await runner.setup()
    site = web.TCPSite(
        runner,
        host="localhost", port=SOCKET_SERVER_PORT,
        backlog=100
    )
    # Start the server
    await site.start()
    print("Awaited Site.Start()")
