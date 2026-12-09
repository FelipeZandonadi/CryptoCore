"""Entrypoint único do CryptoCore.

Uma imagem para todas as camadas: o orquestrador (Step Functions, Airflow,
cron) escolhe qual roda passando o nome como argumento, sem precisar de um
build diferente por camada.

    uv run main.py raw
    uv run main.py trusted
    uv run main.py refined

Exit codes:
    0 - camada rodou até o fim sem falhas
    1 - camada falhou (o orquestrador deve retentar só ela)
    2 - erro de uso (camada desconhecida ou ainda não implementada)
"""

import sys
from importlib import import_module

from raw.utils.logger import get_logger

logger = get_logger(__name__)

LAYERS = ('raw', 'trusted', 'refined')


def _load_runner(layer: str):
    """Importa o runner da camada sob demanda.

    O import é preguiçoso de propósito: camadas ainda não escritas não
    quebram as que já existem.
    """
    return import_module(f'{layer}.runner').runner


def main(argv: list[str]) -> int:
    usage = f'usage: main.py {{{"|".join(LAYERS)}}}'

    if len(argv) != 1:
        print(usage, file=sys.stderr)
        return 2

    layer = argv[0]

    if layer not in LAYERS:
        print(f'unknown layer {layer!r}\n{usage}', file=sys.stderr)
        return 2

    try:
        runner = _load_runner(layer)
    except (ModuleNotFoundError, AttributeError) as e:
        print(f'layer {layer!r} is not implemented yet ({e})', file=sys.stderr)
        return 2

    try:
        runner()
    except Exception:
        logger.exception(f'Layer {layer!r} failed')
        return 1

    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
