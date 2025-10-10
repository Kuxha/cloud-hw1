#### README (overall project)

### Dining Concierge – Serverless Chatbot (AWS)

A serverless, microservice-based web app that recommends restaurants via chat.
Users interact with an Amazon Lex chatbot, which collects dining preferences, queues the request, and then triggers background Lambdas that query OpenSearch and DynamoDB to email restaurant suggestions via Amazon SES.

### Repository Structure:

frontend/ – Static website (S3-hosted)
lambda-functions/ – Contains LF0, LF1, and LF2 Lambda functions
other-scripts/
 swagger/swagger.yaml – API specification for API Gateway
 yelp/ – Yelp ingestion and OpenSearch indexing scripts
 iam/lf2-trust.json – IAM trust policy for Lambda execution role
 redrive.json – Example DLQ redrive policy
README.md – Documentation overview

If two LF2 files exist, keep only one (preferably lf2-suggestions-worker.py) and ensure the Lambda handler name in the AWS console matches the file name.

### End-to-End Flow:

    - Frontend (S3 static site):
    The web app sends user messages to API Gateway at POST /chatbot.

    - LF0 (API → Lex):
    API Gateway triggers LF0, which forwards text to Amazon Lex V2 RecognizeText and returns the Lex response to the web frontend.

    - Lex + LF1 (Code Hook):
    Lex collects required slots — Location, Cuisine, DiningTime, NumberOfPeople, and Email.
    Once complete, LF1 enqueues a JSON message with these details to an SQS queue (DiningRequestQ1).

    - LF2 (Worker):
    LF2 consumes messages from SQS, queries OpenSearch for restaurants of that cuisine, retrieves details from DynamoDB, and sends an email to the user with restaurant recommendations via SES.

    - EventBridge (optional):
    A scheduled rule can automatically invoke LF2 periodically to process new messages.

    - DLQ (extra credit):
    DiningRequestDLQ is attached to DiningRequestQ1 via a RedrivePolicy.
    Failed messages (like SES rejections in sandbox mode) move to the DLQ for later inspection.

### AWS Components Summary:

S3 – Hosts the frontend static site
API Gateway – Exposes POST /chatbot for frontend
Lambda LF0 – Connects API calls to Lex
Lex – Handles conversation and collects user inputs
Lambda LF1 – Validates slots and enqueues message to SQS
SQS – Buffers requests for async processing
Lambda LF2 – Processes queue, queries data, and sends email
OpenSearch – Index for cuisine-based searches
DynamoDB – Holds full restaurant details
SES – Sends email suggestions to users
EventBridge – Optional scheduled trigger for LF2
DLQ – Captures failed or undeliverable SQS messages

### Data and Indexing:

Yelp scripts load about 1,466 restaurant records across cuisines into DynamoDB.
OpenSearch indexes those records for quick cuisine-based lookups.

### Regions:

Frontend, API Gateway, LF0 – ap-south-1
Lex, SQS, DynamoDB, OpenSearch, SES, LF2 – us-east-1

Cross-region communication works because LF0 calls Lex directly, and LF1/LF2 explicitly target us-east-1 via client configuration.


### DLQ (Extra Credit):

#### Purpose:
Stores failed SQS messages that exceed retry attempts for later inspection.

#### Setup:
Create DiningRequestDLQ and attach it to DiningRequestQ1 using a RedrivePolicy like:
{
"deadLetterTargetArn": "arn:aws:sqs:us-east-1:<account-id>:DiningRequestDLQ",
"maxReceiveCount": 1
}

#### Behavior:
After 1 failed attempt (e.g., SES rejection), message is sent to DLQ.
CloudWatch logs display MessageRejected or other failure reasons.