#!/usr/bin/env python3
# Cron-like scheduler for running pipelines automatically
# This is getting complex, might need proper job queue later

import schedule
import time
import subprocess
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PipelineScheduler:
    def __init__(self):
        self.scheduled_jobs = {}
        
    def schedule_pipeline(self, pipeline_config, cron_expr):
        """Schedule a pipeline to run at specified times"""
        job_name = f"pipeline_{pipeline_config}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        # Parse basic cron expressions (just hourly/daily for now)
        if cron_expr == "0 * * * *":  # Every hour
            job = schedule.every().hour.do(self._run_pipeline, pipeline_config)
        elif cron_expr == "0 0 * * *":  # Daily at midnight  
            job = schedule.every().day.at("00:00").do(self._run_pipeline, pipeline_config)
        elif cron_expr.endswith("minutes"):  # Every X minutes
            minutes = int(cron_expr.split()[0])
            job = schedule.every(minutes).minutes.do(self._run_pipeline, pipeline_config)
        else:
            logger.error(f"Unsupported cron expression: {cron_expr}")
            return False
            
        self.scheduled_jobs[job_name] = job
        logger.info(f"Scheduled pipeline {pipeline_config} with expression {cron_expr}")
        return True
        
    def _run_pipeline(self, pipeline_config):
        """Execute a pipeline"""
        logger.info(f"Running scheduled pipeline: {pipeline_config}")
        try:
            result = subprocess.run([
                'python', 'pipeline_runner.py', pipeline_config
            ], capture_output=True, text=True)
            
            if result.returncode == 0:
                logger.info(f"Pipeline {pipeline_config} completed successfully")
            else:
                logger.error(f"Pipeline {pipeline_config} failed: {result.stderr}")
                
        except Exception as e:
            logger.error(f"Error running pipeline {pipeline_config}: {e}")
            # TODO: add proper error notifications (email, slack, etc)
    
    def start(self):
        """Start the scheduler"""
        logger.info("Starting pipeline scheduler...")
        while True:
            schedule.run_pending()
            time.sleep(30)  # Check every 30 seconds

if __name__ == "__main__":
    scheduler = PipelineScheduler()
    
    # Example: schedule a pipeline to run every hour
    scheduler.schedule_pipeline("example_pipeline.yaml", "0 * * * *")
    
    try:
        scheduler.start()
    except KeyboardInterrupt:
        logger.info("Scheduler stopped")