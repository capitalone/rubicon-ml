from unittest.mock import patch

import pytest
from dash import Dash, html

from rubicon_ml.viz.base import VizBase


class VizBaseTest(VizBase):
    app = Dash(__name__, title="test base")

    @property
    def layout(self):
        return html.Div(id="test-layout")


def test_base_build_layout():
    base = VizBaseTest()
    base.build_layout()

    layout = base.app.layout

    assert len(layout) == 8
    assert layout.children.children[-1].children.id == "test-layout"


def test_base_serve_jupyter_mode_errors():
    base = VizBaseTest()
    base.build_layout()

    with pytest.raises(ValueError) as error:
        base.serve(jupyter_mode="invalid")

    assert "Invalid `jupyter_mode`" in str(error)


def test_base_serve_missing_experiment_errors():
    base = VizBaseTest()
    base.build_layout()
    base.experiments = None

    with pytest.raises(RuntimeError) as error:
        base.serve()

    assert "experiments` can not be None" in str(error)


def test_base_show_does_not_keep_height_and_width_between_calls():
    base = VizBaseTest()

    with patch.object(VizBaseTest, "serve") as mock_serve:
        base.show(height=500, width="80%")
        base.show()

    first_call, second_call = mock_serve.call_args_list

    assert first_call.kwargs["run_server_kwargs"] == {
        "jupyter_height": 500,
        "jupyter_width": "80%",
    }
    assert second_call.kwargs["run_server_kwargs"] == {}


def test_base_show_does_not_change_the_given_run_server_kwargs():
    base = VizBaseTest()
    run_server_kwargs = {"port": 8051}

    with patch.object(VizBaseTest, "serve") as mock_serve:
        base.show(run_server_kwargs=run_server_kwargs, height=500)

    assert run_server_kwargs == {"port": 8051}
    assert mock_serve.call_args.kwargs["run_server_kwargs"] == {
        "port": 8051,
        "jupyter_height": 500,
    }
