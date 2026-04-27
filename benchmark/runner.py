"""
AQE Benchmark Suite - Main Runner

Orchestrates all benchmarks (RQ1, RQ2, RQ3) for comprehensive AQE analysis.
Handles configuration, execution, and report generation.

Usage:
    python runner.py --all                    # Run all benchmarks
    python runner.py --rq1                    # Run RQ1 only
    python runner.py --rq2                    # Run RQ2 only
    python runner.py --rq3                    # Run RQ3 only
    python runner.py --all --config prod      # Run all with production config
    python runner.py --rq1 --config dev       # Run RQ1 with dev config
"""

import argparse
import json
import logging
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional

from config import (
    BenchmarkConfig,
    get_development_config,
    get_production_config,
    get_minimal_config,
)
from benchmark_4_metrics_collector import setup_metrics_logging

# Import benchmark modules
try:
    from benchmark_1_basic_queries import run_rq1
    from benchmark_2_skew_scenarios import run_rq2
    from benchmark_3_format_comparison import run_rq3
except ImportError:
    # Handle different import styles
    from .benchmark_1_basic_queries import run_rq1
    from .benchmark_2_skew_scenarios import run_rq2
    from .benchmark_3_format_comparison import run_rq3


logger = logging.getLogger(__name__)


class BenchmarkRunner:
    """Main runner for AQE benchmark suite."""
    
    def __init__(self, config: BenchmarkConfig = None):
        self.config = config or get_development_config()
        self.results = {}
        self.start_time = None
        self.end_time = None
        
        # Setup output directories
        Path(self.config.output_dir).mkdir(parents=True, exist_ok=True)
        Path(self.config.report_dir).mkdir(parents=True, exist_ok=True)
        
        logger.info(f"Benchmark runner initialized")
        logger.info(f"Config: {self.config.__class__.__name__}")
        logger.info(f"Output: {self.config.output_dir}")
        logger.info(f"Reports: {self.config.report_dir}")
    
    def run_all(self) -> Dict:
        """Run all benchmarks (RQ1, RQ2, RQ3)."""
        logger.info("=" * 80)
        logger.info("RUNNING ALL BENCHMARKS (RQ1, RQ2, RQ3)")
        logger.info("=" * 80)
        
        self.start_time = time.time()
        
        try:
            if self.config.run_rq1:
                self._run_rq1()
            
            if self.config.run_rq2:
                self._run_rq2()
            
            if self.config.run_rq3:
                self._run_rq3()
        
        except Exception as e:
            logger.error(f"Error during benchmark execution: {e}", exc_info=True)
            sys.exit(1)
        
        finally:
            self.end_time = time.time()
            self._generate_summary_report()
    
    def run_rq1_only(self) -> Dict:
        """Run RQ1 benchmark only."""
        logger.info("=" * 80)
        logger.info("RUNNING RQ1: Basic Query Performance")
        logger.info("=" * 80)
        
        self.start_time = time.time()
        try:
            self._run_rq1()
        except Exception as e:
            logger.error(f"Error running RQ1: {e}", exc_info=True)
            sys.exit(1)
        finally:
            self.end_time = time.time()
            self._generate_summary_report()
        
        return self.results
    
    def run_rq2_only(self) -> Dict:
        """Run RQ2 benchmark only."""
        logger.info("=" * 80)
        logger.info("RUNNING RQ2: Skew Scenarios & DPP")
        logger.info("=" * 80)
        
        self.start_time = time.time()
        try:
            self._run_rq2()
        except Exception as e:
            logger.error(f"Error running RQ2: {e}", exc_info=True)
            sys.exit(1)
        finally:
            self.end_time = time.time()
            self._generate_summary_report()
        
        return self.results
    
    def run_rq3_only(self) -> Dict:
        """Run RQ3 benchmark only."""
        logger.info("=" * 80)
        logger.info("RUNNING RQ3: Format Comparison")
        logger.info("=" * 80)
        
        self.start_time = time.time()
        try:
            self._run_rq3()
        except Exception as e:
            logger.error(f"Error running RQ3: {e}", exc_info=True)
            sys.exit(1)
        finally:
            self.end_time = time.time()
            self._generate_summary_report()
        
        return self.results
    
    def _run_rq1(self) -> None:
        """Execute RQ1 benchmark."""
        logger.info("\n[1/3] Starting RQ1: Basic Query Performance...")
        try:
            result = run_rq1(self.config)
            self.results["RQ1"] = result.to_dict()
            logger.info(f"✓ RQ1 completed in {result.duration_minutes:.2f} minutes")
            logger.info(f"  AQE Improvement: {result.aqe_improvement_percent:.2f}%")
        except Exception as e:
            logger.error(f"✗ RQ1 failed: {e}", exc_info=True)
            self.results["RQ1"] = {"status": "FAILED", "error": str(e)}
    
    def _run_rq2(self) -> None:
        """Execute RQ2 benchmark."""
        logger.info("\n[2/3] Starting RQ2: Skew Scenarios & DPP...")
        try:
            result = run_rq2(self.config)
            self.results["RQ2"] = result.to_dict()
            logger.info(f"✓ RQ2 completed in {result.duration_minutes:.2f} minutes")
            logger.info(f"  AQE Improvement: {result.aqe_improvement_percent:.2f}%")
        except Exception as e:
            logger.error(f"✗ RQ2 failed: {e}", exc_info=True)
            self.results["RQ2"] = {"status": "FAILED", "error": str(e)}
    
    def _run_rq3(self) -> None:
        """Execute RQ3 benchmark."""
        logger.info("\n[3/3] Starting RQ3: Format Comparison...")
        try:
            result = run_rq3(self.config, formats=["parquet", "iceberg"])
            self.results["RQ3"] = result.to_dict()
            logger.info(f"✓ RQ3 completed in {result.duration_minutes:.2f} minutes")
        except Exception as e:
            logger.error(f"✗ RQ3 failed: {e}", exc_info=True)
            self.results["RQ3"] = {"status": "FAILED", "error": str(e)}
    
    def _generate_summary_report(self) -> None:
        """Generate summary report of all benchmarks."""
        if not self.results:
            logger.warning("No results to report")
            return
        
        total_time = (self.end_time - self.start_time) / 60
        
        report = {
            "summary": {
                "total_duration_minutes": total_time,
                "start_time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.start_time)),
                "end_time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.end_time)),
                "benchmarks_run": list(self.results.keys()),
            },
            "results": self.results,
        }
        
        # Save summary report
        report_path = Path(self.config.report_dir) / "summary_report.json"
        with open(report_path, "w") as f:
            json.dump(report, f, indent=2)
        
        logger.info("\n" + "=" * 80)
        logger.info("BENCHMARK SUMMARY")
        logger.info("=" * 80)
        logger.info(f"Total Duration: {total_time:.2f} minutes")
        logger.info(f"Benchmarks Run: {', '.join(self.results.keys())}")
        logger.info(f"Report Saved: {report_path}")
        
        # Print improvements if available
        for rq, result in self.results.items():
            if isinstance(result, dict) and "aqe_improvement_percent" in result:
                logger.info(f"{rq} - AQE Improvement: {result['aqe_improvement_percent']:.2f}%")


def create_argument_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser."""
    parser = argparse.ArgumentParser(
        description="AQE Benchmark Suite Runner",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python runner.py --all                    # Run all benchmarks
  python runner.py --rq1                    # Run RQ1 only
  python runner.py --all --config prod      # Use production config
  python runner.py --rq2 --config minimal   # Run RQ2 with minimal config
        """,
    )
    
    # Benchmark selection
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument(
        "--all",
        action="store_true",
        help="Run all benchmarks (RQ1, RQ2, RQ3)"
    )
    group.add_argument(
        "--rq1",
        action="store_true",
        help="Run RQ1 benchmark only (Basic Queries)"
    )
    group.add_argument(
        "--rq2",
        action="store_true",
        help="Run RQ2 benchmark only (Skew Scenarios)"
    )
    group.add_argument(
        "--rq3",
        action="store_true",
        help="Run RQ3 benchmark only (Format Comparison)"
    )
    
    # Configuration selection
    parser.add_argument(
        "--config",
        choices=["dev", "prod", "minimal"],
        default="dev",
        help="Configuration preset (default: dev)"
    )
    
    # Output options
    parser.add_argument(
        "--output",
        type=str,
        help="Custom output directory"
    )
    parser.add_argument(
        "--report-dir",
        type=str,
        help="Custom report directory"
    )
    
    # Optional flags
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose logging"
    )
    
    return parser


def main():
    """Main entry point."""
    parser = create_argument_parser()
    args = parser.parse_args()
    
    # Setup logging
    log_level = logging.DEBUG if args.verbose else logging.INFO
    setup_metrics_logging()
    logging.getLogger().setLevel(log_level)
    
    # Select configuration
    config_map = {
        "dev": get_development_config(),
        "prod": get_production_config(),
        "minimal": get_minimal_config(),
    }
    config = config_map[args.config]
    
    # Override directories if provided
    if args.output:
        config.output_dir = args.output
    if args.report_dir:
        config.report_dir = args.report_dir
    
    # Create runner and execute
    runner = BenchmarkRunner(config)
    
    if args.all:
        runner.run_all()
    elif args.rq1:
        runner.run_rq1_only()
    elif args.rq2:
        runner.run_rq2_only()
    elif args.rq3:
        runner.run_rq3_only()
    
    logger.info("\n✓ Benchmark execution completed successfully!")


if __name__ == "__main__":
    main()
