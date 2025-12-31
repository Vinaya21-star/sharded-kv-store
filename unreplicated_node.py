"""A node that confirms writes without telling its replica. Benchmark only.

It exists to measure what replication costs, and it does lose data when a node
dies.
"""

from node import main
from replication import Node


async def confirm_without_sending(self, shard, entry) -> None:
    pass


if __name__ == "__main__":
    Node.send_to_replica = confirm_without_sending
    main()
