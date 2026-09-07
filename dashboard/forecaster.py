""" The Forecaster class file, this encapsulates the logic for:
    1) Processing sensor readings into the format we use for training and testing datasets
    2) Processing the datasets into the new training and testing datasets considering the start_date.
        The detail is that we work in a sliding window manner, every 4 hours we retrain and forecast
    3) Logic for (re)forecasting and generating the plot.

    The imports and plot settings below come from the "Forecasting: Principles and Practice, the Pythonic Way",
    see Chapter 12 here https://otexts.com/fpppy/12-advanced.html and expand
    the "Load common libraries and settings" dropdown at the very top of the chapter.
"""

import pandas as pd
from statsforecast import StatsForecast
from statsforecast.models import AutoETS
import statsmodels.api as sm

import matplotlib
import matplotlib.dates as matplotdates
import matplotlib.ticker as ticker
from functools import partial, reduce
# From FPP3 book (The Pythonic Way)
import warnings
warnings.filterwarnings(
    "ignore",
    category=UserWarning,
    message=".*FigureCanvasAgg is non-interactive.*"
)
import os
os.environ["NIXTLA_ID_AS_COL"] = "true"
import numpy as np
np.set_printoptions(suppress=True)
np.random.seed(1)
import random
random.seed(1)
import pandas as pd
pd.set_option("max_colwidth", 100)
pd.set_option("display.precision", 3)
from utilsforecast.plotting import plot_series as plot_series_utils
import seaborn as sns
sns.set_style("whitegrid")
import matplotlib.pyplot as plt
plt.style.use("ggplot")
plt.rcParams.update({
    "figure.figsize": (8, 5),
    "figure.dpi": 100,
    "savefig.dpi": 300,
    "figure.constrained_layout.use": True,
    "axes.titlesize": 12,
    "axes.labelsize": 10,
    "xtick.labelsize": 9,
    "ytick.labelsize": 9,
    "legend.fontsize": 9,
    "legend.title_fontsize": 10,
    "grid.alpha": 1.0,
})
import matplotlib as mpl
from cycler import cycler
mpl.rcParams['axes.prop_cycle'] = cycler(color=["#000000", "#000000"])
from fpppy.utils import plot_series
import matplotlib.dates as mdates
# From the book, these are some styles the book creates for the plot_series function.
mpl.colormaps.register(
    mpl.colors.ListedColormap(
        ["#000000", "#2f2fff"], name="black_and_blue"),
    force=True,
)
mpl.colormaps.register(
    mpl.colors.ListedColormap(
        ["#000000", "#D55E00"], name="black_and_orange"),
    force=True,
)
mpl.colormaps.register(
    mpl.colors.ListedColormap(
        ["#000000", "#000000"], name="black"),
    force=True,
)
mpl.colormaps.register(
    mpl.colors.ListedColormap(
        ["#000000", "#569CC6", "#D55F03"],
        name='black_and_2color',
    ),
    force=True
)
mpl.colormaps.register(
    mpl.colors.ListedColormap(
        ["#000000", "#D55F03", "#569CC6", "#13A076"],
        name='black_and_3color',
    ),
    force=True
)
mpl.colormaps.register(
    mpl.colors.ListedColormap(
        ["#000000", "#D55F03", "#569CC6", "#13A076", "#CC79A7"],
        name='black_and_4color',
    ),
    force=True
)
mpl.colormaps.register(
    mpl.colors.ListedColormap(
        ["#D55F03", "#569CC6", "#13A076", "#CC79A7"],
        name='r_colors',
    ),
    force=True
)

# We needed to set this for the Panel Dashboard, otherwise it crashed.
matplotlib.use('Agg')

import statsmodels.api as sm
from matplotlib.ticker import MaxNLocator
from prophet import Prophet
from statsforecast import StatsForecast
from statsforecast.adapters.prophet import AutoARIMAProphet
from statsforecast.models import MSTL, AutoETS, AutoARIMA, ARIMA
from statsmodels.graphics.tsaplots import plot_acf
from statsmodels.tsa.api import VAR
from utilsforecast.evaluation import evaluate
from utilsforecast.feature_engineering import trend, fourier, pipeline
from utilsforecast.losses import rmse, mae, mape, mase, smape
from utilsforecast.preprocessing import fill_gaps
import time
import holidays

class Forecaster():
    """ The Forecaster Class. Holds the logic for aggregating sensor data into an initial dataframe
        similar to the Training and Testing datasets we use. Also holds the logic for transforming and processing
        these dataframes to be ready for our forecasting function. Finally, also holds the logic for retraining, forecasting, and
        generating the plot

        Class members:
            prediction_start_date : date.datetime - Where we should start predicting. Helps us adjust the training and testing dataset accordingly (like a sliding window).
            use_live_data : bool - If set to True, we use sensor readings, which means you have to run tl_starter.py and the Kafka instance. Otherwise uses our already processed dataset
            first_iter : bool - If set to True, at the very beginning, helps us know that we shouldn't slide the window yet. Automatically handled, don't change it.
            last_hours : date.datetime - As we slide the window and reforecast, this variable lets us know the last place we forecasted on.
            hour_window : int - How many hours into the future we should forecast. We set it to 8.
            window_size : int - How much data to consider for training. To speed it up here, I set it to len(ptc_weather_2022) // 2 to halve the data we use.

            ptc_weather : pd.DataFrame - The initial dataframe with all accumulated sensor data for all years.
            ptc_weather_2022 : pd.DataFrame - Contains only the 2022 Data. We use this to slide the window.
            ptc_weather_2023_bkp : pd.DataFrame - The 2023 data with just ["ds". "unique_id", "y"] data to show the ground truth when plotting.
            ptc_weather_2023_dev : pd.DataFrame - The 2023 testing dataset, does not contain the "y" column.
            ptc_weather_2023_synth : pd.DataFrame - The 2023 data with everything in there, to be used for the sliding window retraining when use_live_data=False
            ptc_weather_2023_gt : pd.DataFrame - The 2023 Ground truth data. It will be populated up to the prediction_start_date (or empty if we start at the beginning of 2023).
                When using sensor data, this dataframe is updated with sensor values as we receive them,
                so new sensor readings are transformed and aggregated into values matching what we need for training
    """

    def __init__(self, start_date):
        self.prediction_start_date = start_date
        self.use_live_data = True
        self.first_iter = True
        self.last_hours = self.prediction_start_date#self.ptc_weather_2022["ds"].max()
        self.hour_window = 8

        self.ptc_weather = pd.read_csv("./data/ptc_weather.csv")
        self.ptc_weather["ds"] = pd.to_datetime(self.ptc_weather["ds"])
        self.prepare_2022_data(self.ptc_weather)
        print("FC: PREPARED 2022 DATA")
        self.prepare_2023_data(self.ptc_weather)
        print("FC: PREPARED 2023 DATA")


    def prepare_2022_data(self, ptc_weather):
        """ Prepares the 2022 training data, by adding the holidays information from Estonia to it.

            Arguments:
                ptc_weather : pd.DataFrame - The complete hourly-aggregated dataset we prepared beforehand.

            Creates:
                ptc_weather_2022 : pd.DataFrame - Class Member for 2022 training data.
                window_size : int - Class Member that establishes how much training data to use.
        """
        # 1) Create the holidays object using the holidays library
        ee_holidays = holidays.Estonia(years=[2022])
        # We create a copy with only 2022 data for safe manipulation
        ptc_weather_2022 = ptc_weather[ptc_weather["year"] == 2022].copy()
        # Here we set the holidays
        ptc_weather_2022["is_holiday"] = ptc_weather_2022["ds"].dt.date.map(
            lambda x : 1 if x in ee_holidays else 0
        )
        # Okay, now let's drop whatever we don't need
        self.ptc_weather_2022 = ptc_weather_2022.drop(
            columns=[
                'year', 'month', 'day', 'hour', 'in_sum', 'out_sum', #'day_of_week',
            ]
        )
        # Finally, we set the window size here. I halved it to speed up training time.
        self.window_size = len(self.ptc_weather_2022) // 2

    def prepare_2023_data(self, ptc_weather):
        """ Loads in all data from 2023 that's needed for forecasts

            Arguments:
                ptc_weather : pd.DataFrame - The complete hourly-aggregated dataset we prepared beforehand.

            Creates:
                ptc_weather_2023_bkp : pd.DataFrame - The 2023 data with just ["ds". "unique_id", "y"] data to show the ground truth when plotting.
                ptc_weather_2023_dev : pd.DataFrame - The 2023 testing dataset, does not contain the "y" column.
                ptc_weather_2023_synth : pd.DataFrame - The 2023 data with everything in there, to be used for the sliding window retraining when use_live_data=False
                ptc_weather_2023_gt : pd.DataFrame - The 2023 Ground truth data. It will be populated up to the prediction_start_date (or empty if we start at the beginning of 2023).
                    When using sensor data, this dataframe is updated with sensor values as we receive them,
                    so new sensor readings are transformed and aggregated into values matching what we need for training
        """
        # Create Holidays object with Holiday dates
        ee_holidays = holidays.Estonia(years=[2023])
        # Get 2023 data (no MAD processing on it) (Test data)
        ptc_weather_2023_dev = ptc_weather[ptc_weather["year"] == 2023].copy()
        # Get 2023 data with the actual "y" values on a backup to provide as a red line
        self.ptc_weather_2023_bkp = ptc_weather_2023_dev[["ds", "unique_id", "y"]].copy()

        # Insert holidays on test data
        ptc_weather_2023_dev["is_holiday"] = ptc_weather_2023_dev["ds"].dt.date.map(
            lambda x : 1 if x in ee_holidays else 0
        )
        # Create the 2023 train dataset (so we can move the starting date)
        self.ptc_weather_2023_synth = ptc_weather_2023_dev.copy()
        # Remove the columns from the dev dataset that we won't need (like "y")
        self.ptc_weather_2023_dev = ptc_weather_2023_dev.drop(
            columns=[
                "year", "month", "day", "hour",
                "in_sum", "out_sum", "y" #, "day_of_week"
            ]
        )
        # Ground truth, this helps us know how many rows from 2023 we already got.
        ptc_weather_2023_gt = self.ptc_weather_2023_synth[
            self.ptc_weather_2023_synth["ds"] < self.prediction_start_date
        ][
            ["ds", "y", "unique_id", "day_of_week",
                 "temp_mean", "humidity_mean",
                 "precipitation_mean", "rain_mean",
                 "snowfall_mean", "snow_depth_mean",
                 "wind_speed_mean", "cloud_cover_mean",
                 "cloud_cover_low_mean", "cloud_cover_mid_mean",
                 "cloud_cover_high_mean", "is_holiday"
                ]
        ]
        # If we don't have any rows, then create an empty DF instead.
        if len(ptc_weather_2023_gt) < 1:
            self.ptc_weather_2023_ground_truth = pd.DataFrame({
                "ds":[],
                "unique_id":[],
                "day_of_week":[],
                "temp_mean":[],
                "humidity_mean":[],
                "precipitation_mean":[],
                "rain_mean":[],
                "snowfall_mean":[],
                "snow_depth_mean":[],
                "wind_speed_mean":[],
                "cloud_cover_mean":[],
                "cloud_cover_low_mean":[],
                "cloud_cover_mid_mean":[],
                "cloud_cover_high_mean":[],
                "is_holiday":[]
            })
        else:
            self.ptc_weather_2023_ground_truth = ptc_weather_2023_gt

    def generate_plots(self, pass_gt, moving_forecasts):
        """ Creates a new plot using the forecasts the Forecaster object just generated with the retrained model.

            Arguments:
                pass_gt : pd.DataFrame - The temporary new training set we created by sliding the window using self.last_hours
                moving_forecasts : pd.DataFrame - The dataframe containing model predictions for the next X hours.

            Returns:
                fig : matplotlib plot - The plot we generated using the book's "plot_series" function.
        """
        #print(moving_forecasts[["ds", "MSTL"]])
        #print("---")
        print("last date on which we're starting preds...")
        print(pass_gt[["ds", "y"]].tail(3))

        fig, ax = plt.subplots(figsize=(16, 5))
        plot_series(
            df=self.ptc_weather[self.ptc_weather["ds"] <= pass_gt["ds"].max()],
            forecasts_df=moving_forecasts, #The forecasts we want to show
            models=["MSTL"],
            level=[80, 95],
            max_insample_length=12,
            xlabel="DateTime [1h]", ylabel="People Count",
            title="Hourly foot traffic in Tallinn (MSTL(d, w) + AutoARIMA + Exogenous Integration)",
            palette="black_and_blue", rm_legend=False, ax=ax)
        ax.xaxis.set_major_locator(mdates.HourLocator())
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))

        # Plotting the ground truth data. If we've received it from sensors, this dataframe will tell us how far
        # we've gotten in time.
        if len(self.ptc_weather_2023_ground_truth) < 1:
            print("No data found. Plotting on backup!")
            #latest_date = self.ptc_weather_2022["ds"].max()
            com_data = self.ptc_weather_2023_bkp.head(self.hour_window)
        # Otherwise, let's get the latest date we're on, and get that from the 2023 backup dataframe.
        else:
            print(f"Sensor data ready to print {len(self.ptc_weather_2023_ground_truth)}")
            latest_date = self.ptc_weather_2023_ground_truth["ds"].max()
            com_data = self.ptc_weather_2023_bkp[ #Disconnect is bc black line uses 3MAD data
                self.ptc_weather_2023_bkp["ds"] >= latest_date
            ].head(self.hour_window+1)

        ax.plot(
            com_data["ds"],
            com_data["y"],
            color="red", alpha=0.7
        )
        print("Plots generated!")
        return fig
    
    def send_in_X_hours(self, hour_amount):
        """ This function is used when use_live_data=False to add in X hours of data to the ground_truth.
            It simulates having received and accumulated data from the sensors.

            Arguments:
                hour_amount : int - How many hours of data to add. We set it to 4.
        """
        print(f"Adding {self.hour_window} hours of data synthetically...")

        # Get the data we need to add.
        added_data = self.ptc_weather_2023_synth[
                ["ds", "y", "unique_id", "day_of_week",
                 "temp_mean", "humidity_mean",
                 "precipitation_mean", "rain_mean",
                 "snowfall_mean", "snow_depth_mean",
                 "wind_speed_mean", "cloud_cover_mean",
                 "cloud_cover_low_mean", "cloud_cover_mid_mean",
                 "cloud_cover_high_mean", "is_holiday"
                ]
            ][
                self.ptc_weather_2023_synth["ds"] > self.last_hours
            ].head(hour_amount)
        # Add it to the ground truth dataframe.
        self.ptc_weather_2023_ground_truth = pd.concat([
            self.ptc_weather_2023_ground_truth,
            added_data
        ])
        # Update the last hours we added. We'll move X hours.
        self.last_hours = self.last_hours + pd.Timedelta(hours=hour_amount)
        print(f"DONE. Added {hour_amount} hours of data synthetically.")
        print(f"ptc_weather_2023_ground_truth has len {len(self.ptc_weather_2023_ground_truth)}")
        

    def aggregate_data(self, srdf):
        """ Function to aggregate sensor data when we have set use_live_data=True.
            This means we're receiving sensor data (raw) and we must aggregate it.

            Arguments:
                srdf : pd.DataFrame - Stands for "Sensor Readings DataFrame", it contains the values exactly as the sensors produce them.
        """
        print(f"AGGREGATING DATA {len(srdf)} readings into {len(self.ptc_weather_2023_ground_truth)}")

        # First, let's make sure the timestamp is of type datetime.
        srdf["ts"] = pd.to_datetime(srdf["ts"], utc=True)
        #srdf["ymdh"] = srdf["ts"].map(
        #    lambda some_date: some_date.replace(minute=0)
        #)
        # We add these components to the dataframe to make aggregation easy.
        srdf["year"] = pd.DatetimeIndex(srdf["ts"]).year
        srdf["month"] = pd.DatetimeIndex(srdf["ts"]).month
        srdf["day"] = pd.DatetimeIndex(srdf["ts"]).day
        srdf["hour"] = pd.DatetimeIndex(srdf["ts"]).hour
        # We aggregate the sensor data.
        srdf = srdf.groupby(["year", "month", "day", "hour"], as_index=False).agg({
            "total_count": ["sum"],
            "humidity": ["mean"],
            "temp": ["mean"]
        })
        # Then this next step is to generate a column that tells us what hour this data corresponds to.
        srdf.columns = list(map("".join, srdf.columns.values)) # From behzad.nouri (2014) https://stackoverflow.com/a/26325610
        srdf["ymd_idx"] = pd.to_datetime(
            srdf[["year", "month", "day", "hour"]]
        ).dt.tz_localize(None)
        # And lastly, we must rename the columns because it mangled the original names.
        srdf.rename(columns={
            "total_countsum": "y",
            "humiditymean":"humidity_mean",
            "tempmean":"temp_mean",
            "ymd_idx":"ds"
            },
            inplace=True
        )
        # We drop the temp and humidity data here because we'll use the OpenMeteo data.
        srdf.drop(
            columns=["temp_mean", "humidity_mean", "year", "month", "day", "hour"], # Bc we'll use our own.
            inplace=True
        )
        print("Readings received:")
        print(srdf[srdf["y"].notna()].head(10))
        print("---")

        # Let's see if any of the new dates are already in our Ground Truth.
        # If so, that means we must add them up, not append them as new rows! That would generate repeated hours and the forecaster would fail.
        self.ptc_weather_2023_ground_truth["ds"] = pd.to_datetime(self.ptc_weather_2023_ground_truth["ds"], utc=True).dt.tz_localize(None)
        intermediary_df = self.ptc_weather_2023_ground_truth.merge(
            srdf[["ds", "y"]],
            left_on="ds",
            right_on="ds",
            suffixes=("_left", "_right"),
            how="left"
        )
        #print("Merged aggregate with readings:")
        #print(intermediary_df.head(10))
        #print("---")
        # If we indeed found any matches... (Now with merge left you always get something.)
        if "y_left" in intermediary_df.columns and len(intermediary_df) > 0:
            print("some matches were found!")
            print(intermediary_df[["y_left", "y_right"]])
            # Let's add these up together. "y_right" is set to 0 in case it's NA.
            intermediary_df["y"] = intermediary_df["y_left"] + intermediary_df["y_right"].fillna(0)
            intermediary_df.drop(
                columns=["y_left", "y_right"],
                inplace=True
            )
            # Now we can safely set the new Ground Truth.
            self.ptc_weather_2023_ground_truth = intermediary_df
            #print("After joining the matches-----")
            #print(self.ptc_weather_2023_ground_truth.head(10))
        else:
            print("Merge resulted in an empty df.")

        print("Now merging with the weather data")
        srdf = srdf.merge(
            self.ptc_weather_2023_dev[
                ["ds", "unique_id", "day_of_week",
                 "temp_mean", "humidity_mean",
                 "precipitation_mean", "rain_mean",
                 "snowfall_mean", "snow_depth_mean",
                 "wind_speed_mean", "cloud_cover_mean",
                 "cloud_cover_low_mean", "cloud_cover_mid_mean",
                 "cloud_cover_high_mean", "is_holiday"
                ]
            ],
            left_on="ds",
            right_on="ds",
            how="left" #Prioritize keeping sensor readings!
        )
        print("Look at srdf now:")
        print(srdf[["ds", "y"]].head(10))
        print("---")
        
        # Now let's look at our new dataframe and see what's the latest date on it. Everything after that is new,
        # while everything before must be dropped from the sensor readings to avoid repeating hours in the rows.
        latest_date = intermediary_df["ds"].max()
        if not pd.isnull(latest_date):
            srdf = srdf[srdf["ds"] > latest_date] #This line says: "please remove hours that we already had".
        print(f"Latest date on intermediary_df {latest_date}")

        # Now we concatenate and no repeat hours will be had in the Ground Truth DataFrame.
        self.ptc_weather_2023_ground_truth = pd.concat([
            self.ptc_weather_2023_ground_truth,
            srdf
        ])
        print(f"DATA HAS BEEN AGGREGATED: {len(self.ptc_weather_2023_ground_truth)}")

    
    def forecast(self):
        """ This function performs the forecasting process:
            We adjust the sliding window, create the new training dataset, remove outliers from it with 3*mad,
            we create the new testing dataframe X_df needed for forecasting, and then retrain and forecast with the model.
            We then call for the plot to be generated and return that.

            Returns:
                plot_generated : matplotlib plot - The new plot with the forecast for the next 8 hours.
        """
        print("### GOING INTO THE FORECASTING FUNCTION ###")
        #self.prediction_start_date = self.prediction_start_date + pd.Timedelta(hours=4)
        #print(f"Prediction up until {self.prediction_start_date}")

        window_2022 = self.window_size - len(self.ptc_weather_2023_ground_truth)

        pass_gt = pd.concat([ #We combine the training data + our new entries
            self.ptc_weather_2022.tail(window_2022),
            self.ptc_weather_2023_ground_truth
        ])

        print(f"Getting {window_2022} entries from 2022 | {len(self.ptc_weather_2023_ground_truth)} from 2023")

        # Let's readjust the MAD outlier cleaning
        # Step 1: Calculate the Median for the time series
        median = pass_gt["y"].median()
        # Step 2: Calculate the median absolute deviation
        mad = (pass_gt["y"] - median).abs().median()
        # Step 3: The threshold is 3 times that
        threshold = 3 * mad
        # Then we simply find those values and set it to the median
        pass_gt_3mad = pass_gt.copy()
        pass_gt_3mad.loc[(pass_gt_3mad["y"] - median).abs() > threshold, "y"] = median
        print("3MAD Calculated")

        # Here we find out the max date to create the new dev dataset, looking at 8 hours into the future from here.
        max_date = self.ptc_weather_2023_ground_truth["ds"].max()
        if pd.isnull(max_date):
            max_date = self.ptc_weather_2022["ds"].max()
        
        print(f"Getting data from > {max_date} AND <= {max_date + pd.Timedelta(hours=self.hour_window)}") #- pd.Timedelta(hours=1)
        future_weather = self.ptc_weather_2023_dev.loc[
            (self.ptc_weather_2023_dev["ds"] > max_date ) & #- pd.Timedelta(hours=1)
            (self.ptc_weather_2023_dev["ds"] <= (max_date  + pd.Timedelta(hours=self.hour_window) )) #- pd.Timedelta(hours=1)
        ]
        if (len(future_weather) < 8): # Might happen when starting on January 1st
            future_weather = pd.concat([
                self.ptc_weather_2022.tail(self.hour_window - len(future_weather)).drop(columns=["y"], inplace=False),
                future_weather
            ])
        assert len(future_weather) == self.hour_window, f"Expected {self.hour_window} rows, got {len(future_weather)}" #Has to be 8 hours.
        print("Future Weather assertion passed. Training model...")

        # Setup the model to be trained.
        sf = StatsForecast(
            models=[MSTL(
                season_length=[24, 24*7],
                trend_forecaster=AutoARIMA()
            )],
            freq='1h',
            n_jobs=1,
        )
        print("Model has been created. Forecasting...")
        
        # Model is trained and then predicts here.
        moving_forecasts = sf.forecast(
            h=self.hour_window,
            df=pass_gt_3mad,
            X_df = future_weather,
            level=[80, 95]
        )
        print("DONE. Generating Plots...")
        return self.generate_plots(pass_gt, moving_forecasts)
    
    def _1_data_preprocessing_rfp(self, sensor_readings_df):
        """ This function simply decides what we should do in our data preprocessing step.
            If we set use_live_data to False, then we use the already-processed 2023 data to do the sliding window part.
            But if we want to use live sensor data, then we must aggregate it, and that decides if the window slides, and by how much.

            Arguments:
                sensor_readings_df : pd.DataFrame - The dataframe with sensor readings, we use it when
                    use_live_data = False to tell our Forecaster object to aggregate new entries.
        """
        print("### UPDATING FORECAST ###")
        # STEP 1: Tell sensors to pause.
        #if self.socket_server:
        #    await self.socket_server.pause_clients()
        # STEP 2: Aggregate sensor data + weather data
        if self.use_live_data == False:
            print("Using Synthetic Data")
            if not self.first_iter:
                print("Adding four hours now that first iteration passed.")
                self.send_in_X_hours(hour_amount=4)
        else:
            print("Using real data from sensors in real time.")
            self.aggregate_data(sensor_readings_df)
        print("### DATA HAS BEEN AGGREGATED ###")

    def _2_restart_sensor_readings_df(self):
        """ Simple function to restart the sensor readings. Put here to clean the flow in the function below.

            Returns:
                sensor_readings_df : pd.DataFrame - A new, empty, sensor readings dataframe.
        """
        # STEP 3: Restart sensor readings.
        return pd.DataFrame({
            "andurid_id": [],
            "name": [],
            "ts":[],
            "pir":[],
            "total_count":[],
            "humidity":[],
            "temp":[]
        })

    def run_forecasting_process(self, sensor_readings_df):
        """ Runs the high-level overview process of forecasting and plotting.

            Arguments:
                sensor_readings_df : pd.DataFrame - The sensor readings dataframe, contains the readings as produced by the sensors (raw)

            Returns:
                sensor_readings_df : pd.DataFrame - a new, empty sensor readings dataframe to restart the accumulation process
                new_plot : matplotlib Plot - The plot to be used in the Dashboard.
        """
        self._1_data_preprocessing_rfp(sensor_readings_df)
        sensor_readings_df = self._2_restart_sensor_readings_df()
        # STEP 3: Train the forecasting model
        new_plot = self.forecast()
        # STEP 4: Update the Forecast plot(s)
        print("### FORECASTING DONE, NEW PLOT GENERATED. UPDATING.")
        # STEP 5: Tell sensors to resume
        #if self.socket_server:
        #   await self.socket_server.resume_clients()
        # STEP 6: Tell the forecaster object we've gone through first iter (Now it will start sliding the window)
        if self.first_iter:
            self.first_iter = False
        return sensor_readings_df, new_plot

