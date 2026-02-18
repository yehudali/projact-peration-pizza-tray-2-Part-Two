import uvicorn
from fastapi import FastAPI, UploadFile
import json
from confluent_kafka import Producer, Consumer
from pymongo import MongoClient
import os
from pydantic import BaseModel, Field
from typing import Optional
import uuid


MONGO_URL = os.getenv("MONGO_URL", "mongodb://root:root123@localhost:27017/") 
KAFKA_HOST = os.getenv("KAFKA_HOST", "localhost")
KAFKA_PORT = os.getenv('KAFKA_PORT', '29092')



## MONGO 
claient = MongoClient(MONGO_URL)
db = claient['projact-peration-pizza-tray']
mongo_coll = db['orders']

## kafka_Producer
CONFIG_PRODUCAR:dict = {"bootstrap.servers":f'{KAFKA_HOST}:{KAFKA_PORT}'}
producer = Producer(CONFIG_PRODUCAR)

# ## kafka_Consumer:
# conf:dict = {'bootstrap.servers':f'{KAFKA_HOST}:{KAFKA_PORT}',
#              "group.id": "api",
#     "auto.offset.reset": "earliest"}
# consumer = Consumer(conf)


# colbaek_kafka:
def delivery_report(err, msg):
    if err is not None:
        print(f'insert maseg to kafka is error: {err}')
    else:
        print(f"insert maseg to kafka in topic: name{msg.topic()} prtition[{msg.partition()}]")


app = FastAPI()

class InOrders(BaseModel):
    order_id: str= Field(default_factory=lambda: str(uuid.uuid4()))
    pizza_type: str = Field(...) 
    size: str
    quantity: int
    is_delivery: bool = False
    special_instructions: Optional[str] = Field("")
    status: str = "PREPARING"

# scema
@app.post("/UplodeFile")
def uplaud_orders_file(file:UploadFile):
    data = file.file.read()
    data = data.decode()
    data = json.loads(data)

    orders = []
    for order in data:
      ## validat:
      order = InOrders(**order)
      order = order.model_dump()

      # kafka
      bit_order = json.dumps(order).encode()
      producer.produce(topic="pizza-orders", value=bit_order, callback=delivery_report)

      # mongo
      mongo_coll.insert_one(order.copy())


      #python
      orders.append(order)
    # out of loop do:
    producer.flush()
    
    return {"insertet in kafka topic['pizza-orders'] & mongo-db['orders']" : f"{len(orders)} orders!"}


       




#order = {'order_id': 'order_1001', 
# 'pizza_type': 'Meat Lovers',
#  'size': 'Family', 'quantity': 2, 
# 'is_delivery': True,
#  'special_instructions': 'Informer is moving south on 5th avenue.'}

  #   ''' {'order_id': 'order_1013',
  #  'pizza_type': 'Buffalo Chicken',
  #  'size': 'Medium', 'quantity': 1, 'is_delivery': True, 
  # 'special_instructions': 'Radio silence\nMaintain cover\nAcknowledge\n!!!'}'''

if __name__ == "__main__":
    uvicorn.run("api:app", reload=True)
    



