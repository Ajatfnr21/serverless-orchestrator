"""
High-level workflow orchestration.
"""

import asyncio
import logging
from typing import Dict, Any, List, Optional
from dataclasses import dataclass
from datetime import datetime

from .lambda_runner import LambdaRunner, LambdaFunction
from .step_functions import StepFunction, ExecutionResult

logger = logging.getLogger(__name__)


@dataclass
class WorkflowDefinition:
    """Definition of a workflow."""
    name: str
    step_function: StepFunction
    triggers: List[Dict[str, Any]]
    schedule: Optional[str] = None


class WorkflowOrchestrator:
    """Orchestrate Lambda and Step Function workflows."""
    
    def __init__(self, region: str = "us-east-1", local_mode: bool = True):
        self.region = region
        self.local_mode = local_mode
        self.lambda_runner = LambdaRunner(region=region, local_mode=local_mode)
        self.workflows: Dict[str, WorkflowDefinition] = {}
        self.executions: Dict[str, ExecutionResult] = {}
    
    def register_workflow(self, workflow: WorkflowDefinition):
        """Register a workflow."""
        workflow.step_function.set_lambda_runner(self.lambda_runner)
        self.workflows[workflow.name] = workflow
        logger.info(f"Registered workflow: {workflow.name}")
    
    def register_lambda(self, func_def: LambdaFunction, handler=None):
        """Register a Lambda function."""
        self.lambda_runner.register(func_def, handler)
    
    def start_execution(self, workflow_name: str, input_data: Dict[str, Any],
                        execution_name: Optional[str] = None) -> ExecutionResult:
        """Start a workflow execution."""
        workflow = self.workflows.get(workflow_name)
        if not workflow:
            raise ValueError(f"Workflow {workflow_name} not found")
        
        result = workflow.step_function.execute(input_data, execution_name)
        self.executions[result.execution_arn] = result
        
        return result
    
    def get_execution(self, execution_arn: str) -> Optional[ExecutionResult]:
        """Get execution by ARN."""
        return self.executions.get(execution_arn)
    
    def list_executions(self, workflow_name: Optional[str] = None) -> List[ExecutionResult]:
        """List executions, optionally filtered by workflow."""
        results = list(self.executions.values())
        if workflow_name:
            results = [r for r in results if workflow_name in r.state_machine_arn]
        return results
    
    def deploy_to_aws(self, workflow_name: str):
        """Deploy workflow to AWS (if not in local mode)."""
        if self.local_mode:
            logger.warning("Cannot deploy in local mode")
            return False
        
        try:
            import boto3
            client = boto3.client('stepfunctions', region_name=self.region)
            
            workflow = self.workflows.get(workflow_name)
            if not workflow:
                return False
            
            # Convert to ASL
            asl_definition = workflow.step_function.to_asl()
            
            # Create state machine
            response = client.create_state_machine(
                name=workflow.name,
                definition=json.dumps(asl_definition),
                roleArn="arn:aws:iam::123456789:role/StepFunctionsRole"
            )
            
            logger.info(f"Deployed workflow to AWS: {response['stateMachineArn']}")
            return True
            
        except Exception as e:
            logger.error(f"Deployment failed: {e}")
            return False


import json
