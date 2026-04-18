# Serverless Orchestrator

AWS Lambda + Step Functions orchestration framework with local simulation.

## Features

- **Lambda local runner** - Test Lambda functions locally
- **Step Functions simulation** - State machine execution without AWS
- **ASL support** - Full Amazon States Language support
- **Parallel & Map states** - Complex workflow patterns
- **Choice states** - Conditional branching
- **Error handling** - Retry and catch patterns

## Installation

```bash
pip install -e .
```

## Quick Start

### Lambda Function

```python
from serverless_orchestrator import LambdaRunner, LambdaFunction

def my_handler(event, context):
    return {"statusCode": 200, "body": f"Hello {event.get('name', 'World')}"}

runner = LambdaRunner(local_mode=True)
func = LambdaFunction(
    name="hello-function",
    handler="module.handler",
    runtime="python3.11"
)
runner.register(func, my_handler)

result = runner.invoke("hello-function", {"name": "User"})
print(result.payload)
```

### Step Function

```python
from serverless_orchestrator import StepFunction, State, StateType

# Create workflow
workflow = StepFunction(name="MyWorkflow", start_at="Process")

# Add states
workflow.add_state(State(
    name="Process",
    state_type=StateType.TASK,
    resource="arn:aws:lambda:us-east-1:123:function:process",
    next_state="CheckResult"
))

workflow.add_state(State(
    name="CheckResult",
    state_type=StateType.CHOICE,
    choices=[{
        "Variable": "$.status",
        "StringEquals": "success",
        "Next": "Success"
    }],
    default="ErrorHandler"
))

workflow.add_state(State(
    name="Success",
    state_type=StateType.SUCCEED
))

# Execute
result = workflow.execute({"input": "data"})
print(f"Status: {result.status}")
```

## State Types

- `PASS` - Pass input to output
- `TASK` - Execute Lambda function
- `CHOICE` - Conditional branching
- `WAIT` - Delay execution
- `SUCCEED` - End successfully
- `FAIL` - End with failure
- `PARALLEL` - Execute branches in parallel
- `MAP` - Iterate over items

## License

MIT