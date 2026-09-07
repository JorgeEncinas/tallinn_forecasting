""" This file contains the logic for Starting all Producer sensors. It simply starts them all, they share a client socket.io,
    and we just await it.

    It must be run on its own terminal, while the server is run on another terminal process.
"""
import asyncio
import socketio

from tl_producer import TallinnGateSensorPublisher
from tl_consumer import TallinnGateSensorConsumer
from datetime import datetime, timedelta

from tl_sio_client import PublisherSIOClient
from tl_utils.constants import KAFKA_SERVER_ADDRESS, SOCKET_SERVER_HOST, SOCKET_SERVER_NAMESPACE, SOCKET_SERVER_PORT, START_DATE, TOPIC

# If you want to run less sensors, just comment out some from here.
cameras_considered = set([
"[0] Harju 13",
"[0] Nunne/Suur-Kloostri",
"[1] Nunne/Suur-Kloostri",
"[0] Pikk 72 - Suur Rannavärav",
"[0] Suur-Karja 18",
"[1] Suur-Karja 18",
"[0] Suur-Karja 20-22",
"[1] Suur-Karja 20-22",
"[0] Suurtüki/Laboratooriumi",
"[0] Suurtüki/Laboratooriumi ", #The same one but with a space.
"[0] Toompea/Falgi tee/Komandandi tee",
"[1] Toompea/Falgi tee/Komandandi tee",
"[0] Uus - Väike Rannavärav",
"[0] Valli 4",
"[0] Vana-Viru 12",
"[1] Vana-Viru 12",
"[0] Viru tänav 27",
"[1] Viru tänav 27",
"[0] Väike-Karja 12"
])



async def start_publishers():
    """ Starts all producers and awaits them together so all can keep running as tasks.
    """
    publishers = []
    
    # Initialize the socket client to pass it later to the producers.
    shared_sio = socketio.AsyncClient()

    # Create producers and pass in the AsyncClient (socket.io)
    for index, name in enumerate(cameras_considered):
        publisher = TallinnGateSensorPublisher(
            server_address = KAFKA_SERVER_ADDRESS,
            sensor_name = name,
            alias = name,
            socket_number = index,
            start_date = datetime.fromisoformat("2023-01-09:02:00:00+02:00"),
            task_created = None,
            topic=TOPIC,
            interval_number=2,
            interval_unit="seconds",
            max_iterations="forever", # Two hours' worth of data
            enable_socket=True
        )
        publisher.sio = shared_sio
        publishers.append(publisher)

    # Now let's actually start the socket client. If we did so before without using it, it closes pretty quickly.
    # it's quite sensible and bothersome.
    print(f"Registering Namespace Socket Client to '{SOCKET_SERVER_NAMESPACE}'")
    shared_sio.register_namespace(
        PublisherSIOClient(SOCKET_SERVER_NAMESPACE, publisher)
    )
    print(f"Connecting {SOCKET_SERVER_HOST}:{SOCKET_SERVER_PORT}")
    await shared_sio.connect(
        f"http://127.0.0.1:{SOCKET_SERVER_PORT}",
        namespaces=[SOCKET_SERVER_NAMESPACE]
    )
    
    # Now let's create the tasks for all publishers
    for publisher in publishers:
        #asyncio.create_task(publisher.sio.wait())
        publisher_task = asyncio.create_task(
            publisher.start()
        )
        publisher.task_created = publisher_task
        
    # Finally, we make the tasks run here, when we call "await" on them.
    await asyncio.gather(*[x.task_created for x in publishers])

asyncio.run(start_publishers())