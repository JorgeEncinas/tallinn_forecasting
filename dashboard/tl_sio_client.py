""" This file contains the logic for the Socket Client, meant to be used for debugging in the Future.
    With this you can implement pausing, resuming, and knowing what a producer is doing.

    There is a guide on this here https://python-socketio.readthedocs.io/en/stable/client.html
"""
from __future__ import annotations
import socketio
from typing import TYPE_CHECKING

# This is because we had a circular import issue. This avoids it by telling Python "only do this import when checking the types, not when running".
if TYPE_CHECKING:
    from tl_producer import TallinnGateSensorPublisher

class PublisherSIOClient(socketio.AsyncClientNamespace):
    """ Socket class for the Producers.
    """
    def __init__(self, namespace, sensor_publisher : TallinnGateSensorPublisher):
        super().__init__(namespace)
        self.sensor_publisher = sensor_publisher

    async def on_connect(self):
        """ Simply print that you've connected.
        """
        print("Connection Established")

    async def on_connect_error(self, data):
        """ If we got an error, let's print what that is.
        """
        print("The connection failed!", data)

    async def on_disconnect(self, reason):
        """ Check why we disconnected, because it's probably an error.
        """
        print('disconnected from server')
        if reason == "client disconnect":
            print("Reason: Client Disconnected")
        elif reason == "server disconnect":
            print("Reason: Server Disconnected the Client")
        else:
            print("Reason: ", reason)

    async def on_pause_call(self):
        """ For the future, we want sensors to be able to be paused for debugging
        """
        self.sensor_publisher.state = "Paused"

    async def on_resume_call(self):
        """ For the future, we want sensors to be able to be paused/resumed for debugging
        """
        self.sensor_publisher.state = "Emitting"

    async def on_stop_call(self, data):
        """ For the future, we want sensors to be able to be stopped.
        """
        if data == self.sid:
            await self.sensor_publisher.stop()