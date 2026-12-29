# Copyright 2026-present Orbit Contributors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Opt-in publish/consume contract check against a real Kafka broker."""

from __future__ import annotations

import asyncio
import os
from uuid import uuid4

import pytest
from orbit.events import Event

from orbit_events_kafka import KafkaConfig, KafkaEventTransport


@pytest.mark.live
@pytest.mark.asyncio
async def test_live_kafka_publishes_and_consumes_an_event() -> None:
    servers = os.environ.get("ORBIT_KAFKA_BOOTSTRAP_SERVERS")
    if not servers:
        pytest.skip("Set ORBIT_KAFKA_BOOTSTRAP_SERVERS for the live broker check.")

    suffix = uuid4().hex
    event_name = "integration.ping"
    delivery_key = f"orbit-live-{suffix}"
    received: asyncio.Future[Event[dict[str, str]]] = (
        asyncio.get_running_loop().create_future()
    )
    transport = KafkaEventTransport(
        KafkaConfig(
            bootstrap_servers=tuple(server.strip() for server in servers.split(",")),
            topic_prefix="orbit.integration",
            group_id=f"orbit-live-{suffix}",
        )
    )

    async def handle(event: Event[dict[str, str]]) -> None:
        if event.delivery_key == delivery_key and not received.done():
            received.set_result(event)

    try:
        await transport.subscribe(event_name, handle)
        await transport.publish(
            Event(
                name=event_name,
                payload={"probe": "kafka"},
                delivery_key=delivery_key,
            )
        )
        event = await asyncio.wait_for(received, timeout=20)
    finally:
        await transport.close()

    assert event.name == event_name
    assert event.payload == {"probe": "kafka"}
    assert event.delivery_key == delivery_key
