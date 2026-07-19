# /* ../hummingbot/scripts/bridge_strategy.py */

import json
import os
from decimal import Decimal
from typing import List

import redis
from pydantic import Field

from hummingbot.core.data_type.common import OrderType
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase


class RedisClient:

    def __init__(self):
        self.redis = redis.Redis(
            host="127.0.0.1",
            port=6379,
            password="redisservicepassword",
            decode_responses=True,
        )

    def create_group(self, stream: str, group: str):
        try:
            self.redis.xgroup_create(
                stream,
                group,
                id="0",
                mkstream=True,
            )
        except redis.exceptions.ResponseError:
            pass

    def xreadgroup(
        self,
        group,
        consumer,
        stream,
        count=1,
        block=1000,
    ):
        return self.redis.xreadgroup(
            groupname=group,
            consumername=consumer,
            streams={stream: ">"},
            count=count,
            block=block,
        )

    def xack(
        self,
        stream,
        group,
        message_id,
    ):
        self.redis.xack(
            stream,
            group,
            message_id,
        )


class BridgeStrategyConfig(StrategyV2ConfigBase):

    script_file_name: str = os.path.basename(__file__)

    controllers_config: List[str] = Field(
        default=[],
        exclude=True,
    )


class BridgeStrategy(StrategyV2Base):
    markets = {}

    CONNECTOR = "bybit_testnet"
    PAIR = "BTC-USDT"

    @classmethod
    def init_markets(cls, config):
        cls.markets = {
            cls.CONNECTOR: {cls.PAIR},
        }

    INPUT_STREAM = "hbot:commands"

    GROUP = "hummingbot"
    CONSUMER = "bot-1"

    def __init__(self, connectors, config: BridgeStrategyConfig):

        super().__init__(connectors, config)

        self.redis = RedisClient()

        self.redis.create_group(
            self.INPUT_STREAM,
            self.GROUP,
        )

    def on_tick(self):

        super().on_tick()

        messages = self.redis.xreadgroup(
            group=self.GROUP,
            consumer=self.CONSUMER,
            stream=self.INPUT_STREAM,
            count=10,
            block=1,
        )

        if not messages:
            return

        _, records = messages[0]

        for message_id, command in records:

            command = {
                k: json.loads(v)
                if isinstance(v, str) and v.startswith(("{", "["))
                else v
                for k, v in command.items()
            }

            self.execute_command(command)

            self.redis.xack(
                self.INPUT_STREAM,
                self.GROUP,
                message_id,
            )

    def execute_command(self, command):

        action = command["action"].upper()

        connector = command.get("connector", self.CONNECTOR)
        pair = command.get("pair", self.PAIR)

        if action == "BUY":

            self.buy(
                connector_name=connector,
                trading_pair=pair,
                amount=Decimal(str(command["amount"])),
                order_type=OrderType.MARKET,
            )

        elif action == "SELL":

            self.sell(
                connector_name=connector,
                trading_pair=pair,
                amount=Decimal(str(command["amount"])),
                order_type=OrderType.MARKET,
            )

        elif action == "CANCEL":

            self.cancel(
                connector_name=connector,
                trading_pair=pair,
                order_id=command["order_id"],
            )

        self.logger().info(f"Executed: {command}")
