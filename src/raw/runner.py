from raw.utils.logger import get_logger
from raw.config.env_settings import AWSConfig
from raw.load.aws_s3 import AWSClientS3, AWSServiceS3
from raw.ingestors.base import BaseIngestor, IngestionError
from raw.ingestors.reddit import build_reddit_ingestor
from time import perf_counter as pc


logger = get_logger(__name__)


def runner():
    clock = {'init': pc(), 'end': 0}

    logger.info('CryptoCore raw pipeline start')

    # 1. Storage (compartilhado entre todas as fontes)
    aws_config = AWSConfig()
    aws_client = AWSClientS3(
        aws_access_key_id=aws_config.access_key_id,
        aws_secret_access_key=aws_config.secret_access_key,
        region_name=aws_config.default_region,
    )
    aws_service = AWSServiceS3(
        client=aws_client.client,
        bucket_name=aws_config.bucket_name,
    )

    # 2. Ingestors
    ingestors: list[BaseIngestor] = [
        build_reddit_ingestor(aws_service),
        # build_binance_ingestor(aws_service),
    ]

    # 3. Run (uma fonte com problema não impede as outras de rodar)
    failures: list[str] = []

    for ingestor in ingestors:
        name = type(ingestor).__name__
        try:
            ingestor.run()
        except Exception as e:
            logger.error(f'Ingestor {name} failed: {e}')
            failures.append(name)

    clock['end'] = pc()

    logger.info(
        f'CryptoCore raw pipeline finished in {(clock.get("end") - clock.get("init")):.2f} seconds'
    )

    if failures:
        raise IngestionError(f'Ingestors failed: {", ".join(failures)}')
