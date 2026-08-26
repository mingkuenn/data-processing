# Market Strategy replay system

This repository is to accept a static data source from csv,
then start replaying with user's fixed stratedy.

Objective is to have a simple comparison on 1 single stock, 3 different fixed strategy effectiveness. 

Data Ingestion:
- Accept static csv first
- SMA20/SMA50 to buy/sell/hold signal
- Send signal to MQ for downstream

Decision Engine
- Take signal from mq
- Analyze variables, use strategy to decide action(order)

Market Simulation:
- 

Reflection