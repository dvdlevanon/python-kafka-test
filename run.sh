#!/bin/bash
[ ! -d "venv" ] && python3 -m venv venv
source venv/bin/activate

pip install -r requirements.txt

export KAFKA_BROKERS=
export KAFKA_USERNAME=
export KAFKA_PASSWORD=
export CONSUMER_GROUP=

python main.py $@
