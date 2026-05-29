import asyncio

from pycyphal2 import Instant, Node
from pycyphal2.udp import UDPTransport


class FluxGrip:
    def __init__(self, unique_id):
        self.home = f"fg40_{unique_id}"

        self.node = Node.new(UDPTransport.new(), self.home)

        # Config topic
        self.sub_config = self.node.subscribe("config")  # type: zubax.fluxgrip.Config

        # Ports
        self.pub_feedback = self.node.advertise("feedback")  # type: zubax.fluxgrip.Feedback
        self.sub_command = self.node.subscribe("command")  # type: uavcan.primitive.scalar.Bit

        self.magnet_turned_on: bool = False
        self.can_mtu: int = 8
        self.can_bitrate: int = 1000000
        self.can_count: int = 1

    async def publish_feedback(self):
        await self.pub_can_mtu(Instant.now() + 1.0, self.can_mtu.to_bytes(1, "little"))
        await self.pub_can_bitrate(
            Instant.now() + 1.0, self.can_bitrate.to_bytes(4, "little")
        )
        await self.pub_can_count(
            Instant.now() + 1.0, self.can_count.to_bytes(1, "little")
        )
        await self.pub_feedback(
            Instant.now() + 1.0, self.magnet_turned_on.to_bytes(1, "little")
        )


class Observer:
    def __init__(self, home_to_observe: str):
        self.node = Node.new(UDPTransport.new(), f"observer_{home_to_observe}")
        self.sub_can_mtu = self.node.subscribe(f"/{home_to_observe}/can_mtu")
        self.sub_can_bitrate = self.node.subscribe(f"/{home_to_observe}/can_bitrate")
        self.sub_can_count = self.node.subscribe(f"/{home_to_observe}/can_count")
        self.sub_feedback = self.node.subscribe(f"/{home_to_observe}/feedback")

    async def check_feedback(self):
        await asyncio.gather(
            self._print_arrivals("can_mtu", self.sub_can_mtu),
            self._print_arrivals("can_bitrate", self.sub_can_bitrate),
            self._print_arrivals("can_count", self.sub_can_count),
            self._print_arrivals("feedback", self.sub_feedback),
        )

    async def _print_arrivals(self, name, subscriber):
        async for arrival in subscriber:
            value = int.from_bytes(arrival.message, "little")
            print(f"{self.node.home} {name}: {value}")


async def main():
    fluxgrip_1 = FluxGrip("ae1234")
    fluxgrip_2 = FluxGrip("ae5678")
    observer_1 = Observer(fluxgrip_1.home)
    observer_2 = Observer(fluxgrip_2.home)

    observer_tasks = [
        asyncio.create_task(observer_1.check_feedback()),
        asyncio.create_task(observer_2.check_feedback()),
    ]

    try:
        while True:
            await fluxgrip_1.publish_feedback()
            await fluxgrip_2.publish_feedback()
            await asyncio.sleep(1.0)
    finally:
        for task in observer_tasks:
            task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
