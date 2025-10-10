This folder contains the three AWS Lambda functions used in the Dining Concierge workflow.

lf0-chatbpt-handler.py – LF0 (API → Lex forwarder)
lf1-lexhook.py – LF1 (Lex code hook: validation and enqueue)
lf2-suggestions-worker.py – LF2 (SQS → OpenSearch/DynamoDB → SES worker)

Lambda Handlers (must match AWS console):

LF0 → lf0-chatbpt-handler.lambda_handler
LF1 → lf1-lexhook.lambda_handler
LF2 → lf2-suggestions-worker.lambda_handler

#### LF0 – API to Lex Forwarder

Purpose:
Receives POST requests from API Gateway, extracts user text, and calls Amazon Lex V2 RecognizeText.
Returns a formatted response for the frontend chat UI.

Environment Variables:
LEX_REGION (default: us-east-1)
LEX_BOT_ID
LEX_BOT_ALIAS_ID
LEX_LOCALE_ID (default: en_US)

Permissions:
lex:RecognizeText and CloudWatch Logs access.

Region:
Usually deployed in ap-south-1, calling Lex in us-east-1.

#### LF1 – Lex Code Hook

Purpose:
Handles logic during the Lex conversation.
Validates and collects slot values (location, cuisine, dining time, number of people, email).
Once complete, it sends a structured message to SQS.

Validations:
Email format via regex
Number of people must be a positive integer

Message Format Sent to SQS:
{
"location": "Manhattan",
"cuisine": "indian",
"time": "7 pm",
"party_size": 2,
"email": "user@example.com

",
"request_id": "<lex session id>",
"requested_at": "<UTC timestamp>"
}

Environment Variable:
REQUEST_QUEUE_URL or QUEUE_URL (SQS in us-east-1)

Permissions:
sqs:SendMessage and CloudWatch Logs

#### LF2 – Suggestions Worker

Purpose:
Reads messages from SQS, queries OpenSearch for matching restaurants, fetches details from DynamoDB, and sends emails via SES.

Steps:

    Receive messages from SQS

    Query OpenSearch for cuisine matches

    Retrieve details from DynamoDB

    Send email using SES

    Delete message from SQS upon success

    Failed messages move to DLQ after max retries

Environment Variables:
QUEUE_URL – SQS queue URL
DDB_TABLE – DynamoDB table name
OS_ENDPOINT – OpenSearch endpoint
OS_INDEX – restaurants
SES_REGION – us-east-1
SES_FROM – Verified sender email
NUM_SUGGESTIONS – Number of restaurants to include (default 3)
MAX_PER_RUN – Maximum messages per Lambda run (default 10)

Permissions:
sqs:ReceiveMessage, sqs:DeleteMessage
dynamodb:BatchGetItem
es:ESHttpGet, es:ESHttpPost, es:ESHttpPut
ses:SendEmail
CloudWatch Logs

Region:
us-east-1 (same as other data resources)