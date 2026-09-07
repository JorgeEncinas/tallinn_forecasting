""" In this orchestrating file we start the Panel Dashboard, the Forecaster, the Socket Server, and the Consumer.
"""
from collections import deque

import panel as pn
import holoviews as hv
import param
import asyncio
import socketio

from forecaster import Forecaster
from tl_consumer import TallinnGateSensorConsumer
from tl_sio_server import start_socket_server, TallinnSocketServer
from tl_utils.constants import KAFKA_SERVER_ADDRESS, SOCKET_SERVER_NAMESPACE, TOPIC, CAMERAS_CONSIDERED_SET, START_DATE
import threading
import pandas as pd

hv.extension("bokeh")
pn.extension(
    design="material",
    sizing_mode="stretch_width"
)

# ======================================================
#  SOCKET SERVER (need reference to pass on to Dashboard)
# ======================================================
sio = socketio.AsyncServer(
    async_mode="aiohttp",
    max_http_buffer_size=1000000,
    async_handlers=True,
    ping_timeout=6000000,
    ping_interval=3000000
)
# This is to start the Socket Server, we use our custom instance
socket_server = TallinnSocketServer(SOCKET_SERVER_NAMESPACE)
sio.register_namespace(socket_server)
print("1. Created Socket Server")
# ======================================================

# ======================================================
#  Create Dashboard
# ======================================================
class TallinnDashboard(param.Parameterized):
    """ Class to create the Panel Dashboard.

        Class Members:
            readings : Dict[str, int | float | str] - The dictionary where we store the latest sensor updates, we are observing it to update the dashboard.
            indicators : Dict[str, pn.indicators.Number | pn.widgets.StaticText] - Holds each camera's panel components to display sensor values or its state (e.g. emitting or off)
            sensor_readings_df : pd.DataFrame - Holds the raw sensor readings we receive through the consumer
            socket_server : socketio.AsyncServer - The Socket Server that we need to tell the simulated sensors to pause or stop (future implementation)
            forecast_plot : pn.pane.Matplotlib - The pane where we will place the Forecast we make (every time we retrain and forecast)
            forecaster : Forecaster - Our class that aggregates sensor data, retrains the model, and forecasts again every 4 hours.
            
    """
    readings = param.Dict(default={})

    def __init__(self, socket_server : TallinnSocketServer, **params):
        super().__init__(**params)
        self.indicators = {}
        self.sensor_readings_df = pd.DataFrame({ #This aggregates sensor readings we receive.
            "andurid_id": [],
            "name": [],
            "ts":[],
            "pir":[],
            "total_count":[],
            "humidity":[],
            "temp":[]
        })
        self.socket_server = socket_server
        # The socket server also needs a dashboard reference
        self.socket_server.dashboard = self
        self.forecast_plot = pn.pane.Matplotlib(
            None,
            sizing_mode="stretch_both"
        )
        self.forecaster = Forecaster(START_DATE)
        # For each camera we got in Constants, let's prepare for its readings by setting everything to 0.
        for camera in CAMERAS_CONSIDERED_SET:
            # Let's create the entries in the watched dict
            self.readings[camera] = {
                "last_count_reading": 0,
                "last_temp_reading": 0,
                "last_humid_reading": 0,
                "msg_processed_count": 0,
                "msg_emitted_count": 0,
                "sensor_state": "Off"
            }
            # Here we initialize all Panel components per sensor.
            self.indicators[camera] = {
                ### SECTION: EVERY TIME A CONSUMER READS
                "last_count_reading": pn.indicators.Number(
                    name="Last Count", value=0, format="{value:.2f}",
                    sizing_mode="fixed",
                    width=100, height=50,
                    font_size="12pt",
                    title_size="8pt"
                ),
                #"last_3_avg": pn.indicators.Number(
                #    name="last_3_avg", value=0, format="{value:.2f}"
                #),
                "last_temp_reading": pn.indicators.Number(
                    name="Last Temperature", value=0, format="{value:.2f}",
                    sizing_mode="fixed",
                    width=150, height=80,
                    font_size="12pt",
                    title_size="8pt"
                ),
                "last_humid_reading": pn.indicators.Number(
                    name="Last Humidity", value=0, format="{value:.2f}",
                    sizing_mode="fixed",
                    width=150, height=80,
                    font_size="12pt",
                    title_size="8pt"
                ),
                "msg_processed_count": pn.indicators.Number(
                    name="Msg Received", value=0, format="{value}",
                    sizing_mode="fixed",
                    width=150, height=80,
                    font_size="12pt",
                    title_size="8pt"
                ),
                ### SECTION: WEBSOCKET UPDATES FOR DEBUGGING
                "msg_emitted_count": pn.indicators.Number(
                    name="Msg Emitted", value=0, format="{value}",
                    sizing_mode="fixed",
                    width=150, height=80,
                    font_size="12pt",
                    title_size="8pt"
                ),
                "sensor_state": pn.widgets.StaticText(
                    name="Sensor State", value="Off",
                    sizing_mode="fixed",
                    width=150, height=80,
                    styles={
                        "font-size":"12pt"
                    }
                )
            }

    async def update_forecast(self):
        """ Tells the forecaster to run the re-training and forecasting process.
            We then receive a plot, and we update the Plot panel in dashboard to show the new forecast.
        """
        self.sensor_readings_df, new_plot = self.forecaster.run_forecasting_process(self.sensor_readings_df.copy())
        self.update_forecast_plot(new_plot)
        print("### PLOT UPDATED.")

    def update_forecast_plot(self, new_plot):
        """ Just takes a new plot and sets it on the forecast_plot pane in the Panel Dashboard

            Arguments:
                new_plot - The newly-generated matplotlib plot.
        """
        self.forecast_plot.object = new_plot

    def add_count(self, sensor_name):
        """ Whenever the socket informs us that a producer indeed sent a message to Kafka,
            we take the "Messages Emitted" reading and add 1 to it.
            Then we tell Panel to update it (with trigger)

            Arguments:
                sensor_name : str - The sensor that we should update. We use it as a key, so it must match exactly
        """
        if sensor_name in self.readings:
            self.readings[sensor_name]["msg_emitted_count"]+= 1
            self.param.trigger('readings')

    def accumulate_entry(self, sensor_data):
        """ When we receive a new entry, we append it to our sensor_readings dataframe.

            Arguments:
                sensor_data : Dict[str, float | int | str] - The new sensor reading we received via the Kafka Consumer.
        """
        self.sensor_readings_df = pd.concat([
            self.sensor_readings_df,
            pd.DataFrame({
                "andurid_id": [sensor_data["andurid_id"]],
                "name": [sensor_data["name"]],
                "ts":[sensor_data["ts"]],
                "pir":[sensor_data["pir"]],
                "total_count":[sensor_data["in_count"] + sensor_data["out_count"]],
                "humidity":[sensor_data["humidity"]],
                "temp":[sensor_data["temp"]]
            })
        ])

    def update_latest_reading(self, sensor_data):
        """ Updates the readings dictionary with the latest sensor reading,
            then we tell Panel to update the indicators

            Arguments:
                sensor_data : Dict[str, int | float | str] - A new sensor reading obtained via the Kafka Consumer
        """

        # First we make the sensor name easier to use for us.
        sname = sensor_data["name"]

        # If the sensor indeed exists
        if sname in self.readings:
            # Latest count is updated as sum of in and out
            self.readings[sname][
                "last_count_reading"
            ] = sensor_data["in_count"] + sensor_data["out_count"]
            # Latest temperature update
            self.readings[sname][
                "last_temp_reading"
            ] = sensor_data["temp"]
            # Latest humidity update
            self.readings[sname][
                "last_humid_reading"
            ] = sensor_data["humidity"]
            # And we update the count for how many messages we've processed.
            self.readings[sname][
                "msg_processed_count"
            ] += 1
        else:
            # If the sensor is new, just as a failsafe, we add a new sensor to the readings dictionary.
            self.readings[sname] = {
                "last_count_reading": sensor_data["in_count"] + sensor_data["out_count"],
                "last_temp_reading": sensor_data["temp"],
                "last_humid_reading": sensor_data["humidity"],
                "msg_processed_count": 1,
                "msg_emitted_count": 0,
                "sensor_status": "Emitting"
            }
        # Tell Panel to update the indicators
        self.param.trigger('readings')

    def update_state(self, sensor_name, sensor_state):
        """ Whenever the socket informs us that a producer's state has changed, we update the readings dictionary

            Arguments:
                sensor_name : str - The sensor to be updated. Used as a dictionary key
                sensor_state : "Off" | "Paused" | "Emitting" - Tells us what the sensor's currently doing. In the future we will implement pausing.
        """
        # If the sensor exists in our dictionary
        if sensor_name in self.readings:
            # AND if the state we received isn't already it's current state, then we update.
            if self.readings[sensor_name]["sensor_state"] != sensor_state:
                self.readings[sensor_name]["sensor_state"] = sensor_state
                # We tell panel to update the dashboard indicators.
                self.param.trigger('readings')
    
    @param.depends("readings", watch=True)
    def _on_readings_update(self):
        """ Whenever we call to trigger the "readings" dictionary,
            this function runs and updates the indicators.
        """
        # For each camera
        for key in self.readings.keys():
            entry_dict = self.readings[key]
            # Update each indicator in that camera
            for indicator_key in self.indicators[key].keys():
                self.indicators[key][indicator_key].value = entry_dict[indicator_key]

    @param.depends("readings")
    def view(self):
        """ Creates the Panel Dashboard View. It's a simple collection of Flexboxes (thus far)

            Returns:
                dashboard_view : pn.Flexbox - The panel elements: A flexbox with a flexbox to the left for indicators and one to the right for the forecasting plot.
        """

        # This is the left side FlexBox containing all indicators.
        indicators_panel = pn.FlexBox(
            *[  # For Each sensor, we create a smaller FlexBox to hold our items.
                pn.FlexBox( #Column flexbox
                    pn.pane.Markdown(f"#### {camera_name}"), #The top row contains the title
                    pn.FlexBox( #This is the second row, contains last count, temperature, and humidity
                        indicator["last_count_reading"],
                        indicator["last_temp_reading"],
                        indicator["last_humid_reading"],
                        flex_direction="row",
                        align_items="center",
                        justify_content="flex-start",
                        styles={"gap": "4px"}
                    ),
                    pn.FlexBox( #The third row contains sensor state, how many msgs have been emitted, how many processed.
                        indicator["sensor_state"],
                        indicator["msg_processed_count"],
                        indicator["msg_emitted_count"],
                        flex_direction="row",
                        align_items="center",
                        justify_content="flex-start",
                        styles={"gap": "4px"}
                    ),
                    flex_direction="column",
                    flex_wrap="wrap",
                    align_items="center",
                    justify_content="flex-start",
                    styles={
                        "gap": "4px",
                        "height":"fit-content",
                        "border": "1px solid black",
                        "margin": "5px 0"
                    }
                )
                for camera_name, indicator in self.indicators.items()
            ],
            flex_direction="row",
            flex_wrap="wrap",
            align_items="flex-start",
            styles={
                "width":"40%",
                "height":"100%",
                "overflow-y":"scroll"
            }
        )

        # This is the forecasting plot on the right side.
        forecast_panel = pn.FlexBox(
            self.forecast_plot,
            flex_direction="column",
            align_items="center",
            justify_content="center",
            sizing_mode="stretch_both",
            styles={
                "width":"60%",
                "height":"100%"
            }
        )

        # The FlexBox spanning the whole page, contains the left and right sides.
        return pn.FlexBox(
            indicators_panel,
            forecast_panel,
            flex_direction="row",
            align_items="stretch",
            sizing_mode="stretch_both",
            styles={
                "width":"100%",
                "height":"100%",
                "margin":"0",
                "padding":"0"
            }
        )
        
# We create the dashboard.
dashboard = TallinnDashboard(socket_server)
print("2. Created Dashboard object")

# And this template holds our dashboard.
template = pn.template.MaterialTemplate(
    site="Panel",
    title='Old Town Tallinn Foot Traffic Dashboard',
    sidebar=[],
    main=[dashboard.view()]
)

print("3. Created Panel template")
# ====================================================================================

# ======================================================
#  CREATING THE CONSUMER
# ======================================================
consumer = TallinnGateSensorConsumer(
    server_address=KAFKA_SERVER_ADDRESS,
    alias="forecasting_cn",
    #objective="forecast_acc",
    group_id="forecast_acc",
    topic=TOPIC,
    dashboard = dashboard,
    interval_number=60,   # run for 60 minutes then flush and stop
    interval_unit="minutes"
)
print("5. Created Consumer")
# ======================================================

async def call_update_forecast():
    """ Function that runs forever, every X seconds it
        will tell the Forecaster to retrain, forecasts, and generate a new plot
    """
    print("Started infinite update forecast loop task")
    while True:
        # Every 2 seconds, 10 mins pass, hence 6 times that is an hour. 4 times that is 4 hours.
        # Total: 48 seconds. But due to this being a very tight timeframe in one computer, I wait a little more.
        await asyncio.sleep(60)
        await dashboard.update_forecast()

def start_panel():
    """ Simple wrapper function to start the panel.
    """
    pn.serve(template, port=5006)

async def main():
    """ Function that starts the panel process, the socket server, and the consumer.
        Must be async since we need things to run concurrently.
    """
    # First, we needed to move the panel app to a different thread, otherwise
    # the rest of the things in here didn't run.
    panel_thread = threading.Thread(target=start_panel)
    panel_thread.daemon = True
    panel_thread.start()
    print("6. Started Panel Thread")
    # Then we await the initialization of the Socket Server
    await start_socket_server(sio)
    print("7. Started Socket Server")
    # Then we tell the dashboard to do its first forecast!
    # If you're running the sensors, please wait for this to finish before running tl_starter.py
    # Otherwise, you'll get Connection Rejected because the process is busy with this part!
    await dashboard.update_forecast()
    print("8. Updated forecast")
    #loop = asyncio.get_event_loop()
    # Asyncio requires us to be very explicit with how we run async tasks
    # Here we're telling it to run these things together, and to wait until they finish.
    await asyncio.gather(
        consumer.start(),
        asyncio.Event().wait(),
        call_update_forecast()
    )
    
# Start!
asyncio.run(main())
