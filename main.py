"""
Main pipeline orchestrator.
"""
import argparse
import sys
from pathlib import Path

from loguru import logger

from src.etl.ingest import ingest_data
from src.etl.validate import validate_data
from src.etl.transform import transform_data
from src.etl.export import export_data
from src.utils.io import load_config, ensure_dir


def setup_logging(config):
    """Configure logging."""
    log_path = config['paths']['logs']
    ensure_dir(log_path)
    
    log_config = config.get('logging', {})
    log_level = log_config.get('level', 'INFO')
    log_format = log_config.get('format', '{time} | {level} | {message}')
    
    logger.remove()  # Remove default handler
    logger.add(
        sys.stderr,
        format=log_format,
        level=log_level
    )
    logger.add(
        f"{log_path}/pipeline_{{time}}.log",
        rotation=log_config.get('rotation', '10 MB'),
        retention=log_config.get('retention', '30 days'),
        format=log_format,
        level=log_level
    )


def run_pipeline(source: str, entity_type: str, config_path: str = "configs/config.yaml"):
    """
    Run the complete ETL pipeline with Medallion Architecture.
    
    Bronze -> Silver -> Gold
    
    Args:
        source: Source file or directory
        entity_type: Type of data (athletes, events, performances)
        config_path: Path to config file
    """
    logger.info("=" * 80)
    logger.info(f"Starting Medallion Pipeline for {entity_type} from {source}")
    logger.info("=" * 80)
    
    # Load configuration
    config = load_config(config_path)
    setup_logging(config)
    
    try:
        # Step 1: Ingest to Bronze (raw data)
        logger.info("BRONZE LAYER: Data Ingestion")
        df_bronze = ingest_data(source, entity_type)
        count_bronze = df_bronze.count()
        logger.info(f"✓ Bronze: {count_bronze} records ingested")
        
        if count_bronze == 0:
            logger.warning("No data to process. Exiting.")
            return
        
        # Step 2: Validate and promote to Silver (clean data)
        logger.info("SILVER LAYER: Data Validation & Cleaning")
        df_silver, validation_report = validate_data(df_bronze, entity_type)
        count_silver = df_silver.count()
        logger.info(f"✓ Silver: {count_silver} valid records")
        logger.info(f"  Validation report: {validation_report}")
        
        if count_silver == 0:
            logger.error("No valid records after validation. Exiting.")
            return
        
        # Step 3: Transform and promote to Gold (business-ready)
        logger.info("GOLD LAYER: Data Transformation & Enrichment")
        df_gold = transform_data(df_silver, entity_type)
        count_gold = df_gold.count()
        logger.info(f"✓ Gold: {count_gold} transformed records")
        
        # Step 4: Export from Gold (final outputs)
        logger.info("EXPORT: Generating outputs from Gold layer")
        output_filename = f"{entity_type}_final"
        exported = export_data(df_gold, output_filename)
        
        logger.info("Pipeline completed successfully!")
        logger.info(f"Exported files: {exported}")
        
        # Summary
        logger.info("=" * 80)
        logger.info("MEDALLION PIPELINE SUMMARY")
        logger.info(f"  Entity Type: {entity_type}")
        logger.info(f"  Source: {source}")
        logger.info(f"  Bronze (raw): {count_bronze} records")
        logger.info(f"  Silver (validated): {count_silver} records")
        logger.info(f"  Gold (transformed): {count_gold} records")
        logger.info(f"  Output files: {list(exported.values())}")
        logger.info("=" * 80)
        
    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        logger.exception(e)
        sys.exit(1)


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description='Athletics Data Pipeline')
    parser.add_argument(
        'source',
        type=str,
        help='Source file or directory path'
    )
    parser.add_argument(
        'entity_type',
        type=str,
        choices=['athletes', 'events', 'performances'],
        help='Type of data to process'
    )
    parser.add_argument(
        '--config',
        type=str,
        default='configs/config.yaml',
        help='Path to configuration file'
    )
    
    args = parser.parse_args()
    
    run_pipeline(args.source, args.entity_type, args.config)


if __name__ == "__main__":
    main()
