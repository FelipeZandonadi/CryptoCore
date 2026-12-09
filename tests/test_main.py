import pytest
from unittest.mock import MagicMock, patch

from main import LAYERS, main


def test_routes_to_the_requested_layer():
    """Should import and call the runner of the layer passed as argument."""
    mock_runner = MagicMock()

    with patch('main._load_runner', return_value=mock_runner) as mock_load:
        assert main(['raw']) == 0

        mock_load.assert_called_once_with('raw')
        mock_runner.assert_called_once_with()


@pytest.mark.parametrize('layer', LAYERS)
def test_every_declared_layer_is_routable(layer):
    """Every name in LAYERS must reach _load_runner, not the usage error."""
    with patch('main._load_runner', return_value=MagicMock()) as mock_load:
        assert main([layer]) == 0
        mock_load.assert_called_once_with(layer)


def test_returns_1_when_the_layer_fails():
    """A failing runner must exit non-zero so the orchestrator can retry."""
    mock_runner = MagicMock(side_effect=Exception('boom'))

    with patch('main._load_runner', return_value=mock_runner):
        assert main(['raw']) == 1


def test_returns_2_for_unknown_layer():
    assert main(['bronze']) == 2


@pytest.mark.parametrize('argv', [[], ['raw', 'trusted']], ids=['none', 'two'])
def test_returns_2_for_wrong_argument_count(argv):
    assert main(argv) == 2


def test_returns_2_when_the_layer_is_not_implemented_yet():
    """Declared but unwritten layers are a usage error, not a pipeline failure."""
    with patch('main._load_runner', side_effect=ModuleNotFoundError('no module')):
        assert main(['refined']) == 2
