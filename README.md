## Proof-of-concept Foot Traffic forecasting system for Old Town Tallinn

**Authors:** Jorge Encinas, Het Patel, and Tanishk Singh.

An end-to-end proof-of-concept time series forecasting system that predicts hourly pedestrian counts in Old Town Tallinn, a UNESCO World Heritage site in Estonia.

There are sensors placed all around Old Town Tallinn that count people going in and out through their respective positions, reporting every 10 minutes. We use this data alongside exogenous weather features.

## Model Training

Our specific Time Series Forecasting model uses aggregated sensor counts; thus, we're predicting the foot traffic present in Old Town Tallinn as a whole.

We evaluated several time series forecasting architectures across multiple hyperparameter configurations:
* **MSTL + AutoARIMA** (with exogenous weather variables)
* **ARIMA + Fourier Terms**
* **Prophet**

## Key Model Takeaway
We found that an MSTL model integrated with exogenous weather features achieved the best inference, aided by periodic re-training to mitigate model drift.

On six months worth of data, training takes about a minute or two. As such, we consider it a realistic and pragmatic choice.

## System Development

To demonstrate continuous operation, we built an end-to-end streaming simulation using **Kafka**, **Python (`statsforecast`, `Pandas`)**, and **Panel**:

1. **Ingestion:** Simulated sensors publish 10-minute interval batches via Kafka to mimic live perimeter telemetry.
2. **Forecasting:** The pipeline generates an **8-hour ahead forecast** every **4 hours**.
3. **Drift Mitigation:** The MSTL model periodically retrains on the rolling window of incoming data to adapt to seasonal and behavioral shifts.
4. **Dashboard:** An interactive **Panel** web interface visualizes live sensor readings and the current forecast.