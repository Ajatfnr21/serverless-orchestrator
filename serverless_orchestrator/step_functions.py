"""
AWS Step Functions state machine simulation.
"""

import json
import logging
import time
from enum import Enum, auto
from typing import Dict, Any, List, Optional, Callable
from dataclasses import dataclass, field
from datetime import datetime

logger = logging.getLogger(__name__)


class StateType(Enum):
    """Step Functions state types."""
    PASS = "Pass"
    TASK = "Task"
    CHOICE = "Choice"
    WAIT = "Wait"
    SUCCEED = "Succeed"
    FAIL = "Fail"
    PARALLEL = "Parallel"
    MAP = "Map"


@dataclass
class State:
    """A state in a Step Function."""
    name: str
    state_type: StateType
    resource: Optional[str] = None  # Lambda ARN or local function
    next_state: Optional[str] = None
    input_path: Optional[str] = None
    output_path: Optional[str] = None
    result_path: Optional[str] = None
    parameters: Optional[Dict] = None
    result: Optional[Any] = None
    wait_seconds: Optional[int] = None
    choices: Optional[List[Dict]] = None
    default: Optional[str] = None
    retry: Optional[List[Dict]] = None
    catch: Optional[List[Dict]] = None
    branches: Optional[List['StepFunction']] = None
    iterator: Optional['StepFunction'] = None
    items_path: Optional[str] = None
    cause: Optional[str] = None
    error: Optional[str] = None
    end: bool = False


@dataclass
class ExecutionResult:
    """Result of a state machine execution."""
    execution_arn: str
    state_machine_arn: str
    name: str
    status: str  # RUNNING, SUCCEEDED, FAILED, TIMED_OUT, ABORTED
    start_date: datetime
    stop_date: Optional[datetime] = None
    input_data: Dict = field(default_factory=dict)
    output_data: Dict = field(default_factory=dict)
    error: Optional[str] = None
    execution_history: List[Dict] = field(default_factory=list)


class StepFunction:
    """Step Functions state machine."""
    
    def __init__(self, name: str, start_at: str, timeout_seconds: int = 300):
        self.name = name
        self.start_at = start_at
        self.timeout_seconds = timeout_seconds
        self.states: Dict[str, State] = {}
        self._lambda_runner = None
        self._comment = ""
        self._version = "1.0"
    
    def add_state(self, state: State):
        """Add a state to the state machine."""
        self.states[state.name] = state
    
    def set_lambda_runner(self, runner):
        """Set the Lambda runner for Task states."""
        self._lambda_runner = runner
    
    def to_asl(self) -> Dict[str, Any]:
        """Convert to Amazon States Language (ASL)."""
        asl = {
            "Comment": self._comment,
            "StartAt": self.start_at,
            "TimeoutSeconds": self.timeout_seconds,
            "Version": self._version,
            "States": {}
        }
        
        for name, state in self.states.items():
            state_def = {"Type": state.state_type.value}
            
            if state.resource:
                state_def["Resource"] = state.resource
            if state.next_state:
                state_def["Next"] = state.next_state
            if state.end:
                state_def["End"] = True
            if state.input_path:
                state_def["InputPath"] = state.input_path
            if state.output_path:
                state_def["OutputPath"] = state.output_path
            if state.result_path:
                state_def["ResultPath"] = state.result_path
            if state.parameters:
                state_def["Parameters"] = state.parameters
            if state.choices:
                state_def["Choices"] = state.choices
            if state.default:
                state_def["Default"] = state.default
            if state.retry:
                state_def["Retry"] = state.retry
            if state.catch:
                state_def["Catch"] = state.catch
            if state.branches:
                state_def["Branches"] = [b.to_asl() for b in state.branches]
            if state.iterator:
                state_def["Iterator"] = state.iterator.to_asl()
            if state.items_path:
                state_def["ItemsPath"] = state.items_path
            if state.cause:
                state_def["Cause"] = state.cause
            if state.error:
                state_def["Error"] = state.error
            if state.result:
                state_def["Result"] = state.result
            if state.wait_seconds:
                state_def["Seconds"] = state.wait_seconds
            
            asl["States"][name] = state_def
        
        return asl
    
    def execute(self, input_data: Dict[str, Any], execution_name: Optional[str] = None) -> ExecutionResult:
        """Execute the state machine."""
        import uuid
        
        execution_arn = f"arn:aws:states:us-east-1:123456789:execution:{self.name}:{execution_name or str(uuid.uuid4())[:8]}"
        
        result = ExecutionResult(
            execution_arn=execution_arn,
            state_machine_arn=f"arn:aws:states:us-east-1:123456789:stateMachine:{self.name}",
            name=execution_name or str(uuid.uuid4())[:8],
            status="RUNNING",
            start_date=datetime.now(),
            input_data=input_data,
            execution_history=[]
        )
        
        current_data = input_data
        current_state_name = self.start_at
        start_time = time.time()
        
        try:
            while current_state_name:
                if time.time() - start_time > self.timeout_seconds:
                    result.status = "TIMED_OUT"
                    result.error = "Execution exceeded timeout"
                    break
                
                state = self.states.get(current_state_name)
                if not state:
                    result.status = "FAILED"
                    result.error = f"State {current_state_name} not found"
                    break
                
                # Record state entry
                history_entry = {
                    "timestamp": datetime.now().isoformat(),
                    "type": "TaskStateEntered" if state.state_type == StateType.TASK else "StateEntered",
                    "state": current_state_name,
                    "input": current_data
                }
                
                # Execute state
                try:
                    output = self._execute_state(state, current_data)
                    history_entry["output"] = output
                    history_entry["type"] = "StateSucceeded"
                    result.execution_history.append(history_entry)
                    
                    current_data = output
                    
                    # Determine next state
                    if state.end or state.state_type == StateType.SUCCEED:
                        result.status = "SUCCEEDED"
                        current_state_name = None
                    elif state.state_type == StateType.FAIL:
                        result.status = "FAILED"
                        result.error = state.cause or state.error or "State failed"
                        current_state_name = None
                    elif state.state_type == StateType.CHOICE:
                        current_state_name = self._evaluate_choice(state, current_data)
                    else:
                        current_state_name = state.next_state
                        
                except Exception as e:
                    history_entry["error"] = str(e)
                    result.execution_history.append(history_entry)
                    
                    # Try catch if defined
                    if state.catch:
                        current_state_name = state.catch[0].get("Next")
                        current_data = {"Error": str(e), "Cause": str(e)}
                    else:
                        result.status = "FAILED"
                        result.error = str(e)
                        break
            
        except Exception as e:
            result.status = "FAILED"
            result.error = str(e)
        
        result.stop_date = datetime.now()
        result.output_data = current_data if result.status == "SUCCEEDED" else {}
        
        return result
    
    def _execute_state(self, state: State, data: Dict) -> Any:
        """Execute a single state."""
        # Apply input path
        input_data = self._apply_path(data, state.input_path) if state.input_path else data
        
        # Apply parameters
        if state.parameters:
            input_data = self._apply_parameters(input_data, state.parameters)
        
        result = None
        
        if state.state_type == StateType.PASS:
            result = state.result or input_data
            
        elif state.state_type == StateType.TASK:
            result = self._execute_task(state, input_data)
            
        elif state.state_type == StateType.WAIT:
            time.sleep(state.wait_seconds or 0)
            result = input_data
            
        elif state.state_type == StateType.SUCCEED:
            result = input_data
            
        elif state.state_type == StateType.FAIL:
            raise Exception(state.cause or "Fail state reached")
            
        elif state.state_type == StateType.PARALLEL:
            result = self._execute_parallel(state, input_data)
            
        elif state.state_type == StateType.MAP:
            result = self._execute_map(state, input_data)
        
        # Apply result path
        if state.result_path:
            data = self._set_path(data, state.result_path, result)
            result = data
        
        # Apply output path
        if state.output_path:
            result = self._apply_path(result, state.output_path)
        
        return result
    
    def _execute_task(self, state: State, data: Dict) -> Any:
        """Execute a Task state."""
        if not self._lambda_runner:
            logger.warning("No Lambda runner set, returning input as output")
            return data
        
        if state.resource and state.resource.startswith("arn:aws:lambda:"):
            # Extract function name from ARN
            function_name = state.resource.split(":")[-1]
            
            # Invoke Lambda
            lambda_result = self._lambda_runner.invoke(function_name, data)
            
            if lambda_result.error:
                raise Exception(lambda_result.error)
            
            return lambda_result.payload or {}
        
        return data
    
    def _evaluate_choice(self, state: State, data: Dict) -> Optional[str]:
        """Evaluate Choice state conditions."""
        if not state.choices:
            return state.default
        
        for choice in state.choices:
            if self._evaluate_condition(choice, data):
                return choice.get("Next")
        
        return state.default
    
    def _evaluate_condition(self, choice: Dict, data: Dict) -> bool:
        """Evaluate a single choice condition."""
        variable = choice.get("Variable", "")
        value = self._get_path(data, variable.replace("$.", ""))
        
        if "Equals" in choice:
            return value == choice["Equals"]
        if "GreaterThan" in choice:
            return value > choice["GreaterThan"]
        if "LessThan" in choice:
            return value < choice["LessThan"]
        if "GreaterThanEquals" in choice:
            return value >= choice["GreaterThanEquals"]
        if "LessThanEquals" in choice:
            return value <= choice["LessThanEquals"]
        if "BooleanEquals" in choice:
            return bool(value) == choice["BooleanEquals"]
        if "StringEquals" in choice:
            return str(value) == choice["StringEquals"]
        if "IsPresent" in choice:
            return (value is not None) == choice["IsPresent"]
        
        return False
    
    def _execute_parallel(self, state: State, data: Dict) -> List:
        """Execute Parallel state branches."""
        results = []
        for branch in state.branches or []:
            branch_result = branch.execute(data)
            results.append(branch_result.output_data)
        return results
    
    def _execute_map(self, state: State, data: Dict) -> List:
        """Execute Map state over items."""
        items_path = state.items_path or "$.items"
        items = self._get_path(data, items_path.replace("$.", "")) or []
        
        results = []
        for item in items:
            if state.iterator:
                result = state.iterator.execute({"item": item})
                results.append(result.output_data)
        
        return results
    
    def _get_path(self, data: Dict, path: str) -> Any:
        """Get value at JSONPath."""
        parts = path.split(".")
        current = data
        for part in parts:
            if isinstance(current, dict):
                current = current.get(part)
            elif isinstance(current, list) and part.isdigit():
                current = current[int(part)] if int(part) < len(current) else None
            else:
                return None
        return current
    
    def _apply_path(self, data: Dict, path: str) -> Any:
        """Apply JSONPath to extract data."""
        if path == "$":
            return data
        return self._get_path(data, path.replace("$.", ""))
    
    def _set_path(self, data: Dict, path: str, value: Any) -> Dict:
        """Set value at JSONPath."""
        if path == "$":
            return value if isinstance(value, dict) else {"result": value}
        
        result = dict(data)
        parts = path.replace("$.", "").split(".")
        current = result
        
        for part in parts[:-1]:
            if part not in current:
                current[part] = {}
            current = current[part]
        
        current[parts[-1]] = value
        return result
    
    def _apply_parameters(self, data: Dict, params: Dict) -> Dict:
        """Apply parameters to input."""
        result = {}
        for key, value in params.items():
            if isinstance(value, str) and value.startswith("$."):
                result[key] = self._get_path(data, value[2:])
            else:
                result[key] = value
        return result


def create_basic_workflow(name: str, lambda_arn: str) -> StepFunction:
    """Create a basic workflow with Task and Choice states."""
    workflow = StepFunction(name, start_at="ProcessData")
    
    # Add states
    workflow.add_state(State(
        name="ProcessData",
        state_type=StateType.TASK,
        resource=lambda_arn,
        next_state="CheckResult",
        result_path="$.process_result"
    ))
    
    workflow.add_state(State(
        name="CheckResult",
        state_type=StateType.CHOICE,
        choices=[{
            "Variable": "$.process_result.status",
            "StringEquals": "success",
            "Next": "Success"
        }],
        default="HandleError"
    ))
    
    workflow.add_state(State(
        name="Success",
        state_type=StateType.SUCCEED
    ))
    
    workflow.add_state(State(
        name="HandleError",
        state_type=StateType.TASK,
        resource=lambda_arn.replace("ProcessData", "ErrorHandler"),
        end=True
    ))
    
    return workflow
