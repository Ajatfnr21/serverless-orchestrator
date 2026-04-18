"""
AWS Lambda function runner with local simulation.
"""

import json
import logging
import time
import importlib
import sys
from datetime import datetime
from typing import Dict, Any, Callable, Optional
from dataclasses import dataclass, field
from pathlib import Path
import subprocess
import tempfile
import os

logger = logging.getLogger(__name__)


@dataclass
class LambdaContext:
    """Simulated Lambda context."""
    function_name: str
    memory_limit_in_mb: int = 128
    invoked_function_arn: str = ""
    aws_request_id: str = ""
    log_group_name: str = ""
    log_stream_name: str = ""
    
    def get_remaining_time_in_millis(self) -> int:
        return 300000  # 5 minutes


@dataclass
class LambdaResult:
    """Result from Lambda execution."""
    status_code: int
    payload: Any
    duration_ms: float
    memory_used_mb: int = 0
    log_output: str = ""
    error: Optional[str] = None


@dataclass
class LambdaFunction:
    """Definition of a Lambda function."""
    name: str
    handler: str
    runtime: str = "python3.11"
    memory_size: int = 128
    timeout: int = 30
    environment: Dict[str, str] = field(default_factory=dict)
    code_path: str = ""
    description: str = ""
    layers: list = field(default_factory=list)


class LambdaRunner:
    """Run Lambda functions locally or on AWS."""
    
    RUNTIMES = {
        "python3.8": "python3.8",
        "python3.9": "python3.9",
        "python3.10": "python3.10",
        "python3.11": "python3.11",
        "python3.12": "python3.12",
    }
    
    def __init__(self, region: str = "us-east-1", local_mode: bool = True):
        self.region = region
        self.local_mode = local_mode
        self._functions: Dict[str, LambdaFunction] = {}
        self._handlers: Dict[str, Callable] = {}
    
    def register(self, func_def: LambdaFunction, handler: Optional[Callable] = None):
        """Register a Lambda function."""
        self._functions[func_def.name] = func_def
        if handler:
            self._handlers[func_def.name] = handler
        logger.info(f"Registered Lambda function: {func_def.name}")
    
    def invoke(self, function_name: str, payload: Dict[str, Any],
               invocation_type: str = "RequestResponse") -> LambdaResult:
        """Invoke a Lambda function."""
        start = time.time()
        
        if function_name not in self._functions:
            return LambdaResult(
                status_code=404,
                payload=None,
                duration_ms=0,
                error=f"Function {function_name} not found"
            )
        
        func_def = self._functions[function_name]
        
        if self.local_mode:
            result = self._invoke_local(func_def, payload)
        else:
            result = self._invoke_aws(func_def, payload, invocation_type)
        
        result.duration_ms = (time.time() - start) * 1000
        return result
    
    def _invoke_local(self, func_def: LambdaFunction, payload: Dict[str, Any]) -> LambdaResult:
        """Invoke function locally."""
        try:
            # Check if we have a registered handler
            if func_def.name in self._handlers:
                handler = self._handlers[func_def.name]
            else:
                # Try to load from file
                handler = self._load_handler(func_def)
            
            # Create context
            context = LambdaContext(
                function_name=func_def.name,
                memory_limit_in_mb=func_def.memory_size,
                invoked_function_arn=f"arn:aws:lambda:{self.region}:123456789:function:{func_def.name}",
                aws_request_id=self._generate_request_id()
            )
            
            # Set environment variables
            old_env = dict(os.environ)
            os.environ.update(func_def.environment)
            
            try:
                # Execute with timeout
                result = self._execute_with_timeout(handler, payload, context, func_def.timeout)
                return LambdaResult(
                    status_code=200,
                    payload=result,
                    duration_ms=0,
                    memory_used_mb=func_def.memory_size
                )
            finally:
                os.environ.clear()
                os.environ.update(old_env)
                
        except Exception as e:
            logger.error(f"Local invocation failed: {e}")
            return LambdaResult(
                status_code=500,
                payload=None,
                duration_ms=0,
                error=str(e)
            )
    
    def _execute_with_timeout(self, handler: Callable, event: Dict, context: LambdaContext,
                               timeout: int) -> Any:
        """Execute handler with timeout."""
        import concurrent.futures
        
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(handler, event, context)
            try:
                return future.result(timeout=timeout)
            except concurrent.futures.TimeoutError:
                raise TimeoutError(f"Function exceeded timeout of {timeout} seconds")
    
    def _load_handler(self, func_def: LambdaFunction) -> Callable:
        """Load handler from code path."""
        if not func_def.code_path:
            raise ValueError("No code_path specified for function")
        
        code_path = Path(func_def.code_path)
        if not code_path.exists():
            raise FileNotFoundError(f"Code path not found: {code_path}")
        
        # Parse handler (file.function)
        parts = func_def.handler.split(".")
        if len(parts) < 2:
            raise ValueError(f"Invalid handler format: {func_def.handler}")
        
        module_name = ".".join(parts[:-1])
        function_name = parts[-1]
        
        # Add code path to sys.path
        if str(code_path.parent) not in sys.path:
            sys.path.insert(0, str(code_path.parent))
        
        # Import module
        module = importlib.import_module(module_name)
        
        # Get handler function
        handler = getattr(module, function_name, None)
        if not handler:
            raise ValueError(f"Handler {function_name} not found in module {module_name}")
        
        return handler
    
    def _invoke_aws(self, func_def: LambdaFunction, payload: Dict[str, Any],
                    invocation_type: str) -> LambdaResult:
        """Invoke function on AWS."""
        try:
            import boto3
            client = boto3.client('lambda', region_name=self.region)
            
            response = client.invoke(
                FunctionName=func_def.name,
                InvocationType=invocation_type,
                Payload=json.dumps(payload)
            )
            
            status_code = response['StatusCode']
            payload_bytes = response['Payload'].read()
            result_payload = json.loads(payload_bytes) if payload_bytes else None
            
            return LambdaResult(
                status_code=status_code,
                payload=result_payload,
                duration_ms=response.get('ResponseMetadata', {}).get('HTTPHeaders', {}).get('x-amzn-Remapped-Invocation-Duration', 0),
                log_output=response.get('LogResult', '')
            )
            
        except Exception as e:
            logger.error(f"AWS invocation failed: {e}")
            return LambdaResult(
                status_code=500,
                payload=None,
                duration_ms=0,
                error=str(e)
            )
    
    def _generate_request_id(self) -> str:
        """Generate a fake AWS request ID."""
        import uuid
        return str(uuid.uuid4()).replace("-", "")
    
    def deploy_package(self, function_name: str, output_path: str):
        """Create deployment package for Lambda."""
        func = self._functions.get(function_name)
        if not func:
            raise ValueError(f"Function {function_name} not found")
        
        import zipfile
        
        output = Path(output_path)
        output.parent.mkdir(parents=True, exist_ok=True)
        
        with zipfile.ZipFile(output, 'w', zipfile.ZIP_DEFLATED) as zf:
            if func.code_path:
                code_path = Path(func.code_path)
                if code_path.is_dir():
                    for file_path in code_path.rglob('*'):
                        if file_path.is_file():
                            arcname = file_path.relative_to(code_path)
                            zf.write(file_path, arcname)
                else:
                    zf.write(code_path, code_path.name)
        
        logger.info(f"Created deployment package: {output}")
        return output


def lambda_handler_decorator(name: str, runtime: str = "python3.11", **kwargs):
    """Decorator to register a function as Lambda handler."""
    def decorator(func):
        func_def = LambdaFunction(
            name=name,
            handler=f"{func.__module__}.{func.__name__}",
            runtime=runtime,
            **kwargs
        )
        runner = LambdaRunner()
        runner.register(func_def, func)
        return func
    return decorator
