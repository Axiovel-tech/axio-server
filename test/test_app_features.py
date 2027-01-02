"""The features the server announces to its clients in SYS-VER."""

from flockwave.server.app import app, handle_SYS_VER
from flockwave.server.model.builders import FlockwaveMessageBuilder


def test_the_show_height_reference_is_announced():
    request = FlockwaveMessageBuilder().create_message({"type": "SYS-VER"})

    body = handle_SYS_VER(request, None, app.message_hub)

    assert body["software"] == "skybrushd"
    assert body["features"] == ["show_height_reference"]
