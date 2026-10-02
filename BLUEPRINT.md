# Experimental Implementation Blueprint

## Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice

---

# 1. Research Purpose

This repository implements the experimental environment for an undergraduate thesis:

**"Benchmarking gRPC and REST Protocol for High-Speed AI Communication in Microservice"**

The primary objective is to experimentally compare the performance of:

1. REST API over HTTP/1.1
2. gRPC over HTTP/2 + Protocol Buffers

when transmitting relatively large image payloads between microservices in an AI-oriented architecture.

The primary research focus is communication protocol performance.

AI model development and classification accuracy are outside the primary research scope.

---

# 2. Experimental Variables

## 2.1 Independent Variable

Communication protocol:

### REST

- HTTP/1.1
- binary image transmission
- appropriate REST payload encoding such as multipart/form-data

### gRPC

- HTTP/2
- Protocol Buffers
- image content represented using Protobuf `bytes`

---

## 2.2 Controlled Variables

The experiment should keep the following equivalent wherever reasonably possible:

- dataset
- selected image files
- image order
- original image bytes
- payload grouping
- Gateway responsibilities
- AI Service
- pretrained model
- model weights
- image decoding
- preprocessing
- inference implementation
- batching strategy
- prediction extraction
- response semantics
- Docker environment
- hardware
- software configuration

---

## 2.3 Dependent Variables

The full experiment will later evaluate:

- Response Time
- Latency
- Throughput
- Network Payload / Traffic Size
- CPU Utilization
- Memory Usage

Internal AI timing may additionally be recorded diagnostically:

- preprocessing duration
- inference duration
- total AI processing duration

These internal timings are intended to help determine whether AI computation becomes a dominant bottleneck.

They are not currently the primary protocol-performance metrics.

---

# 3. High-Level Architecture

The intended architecture is:

                    CLIENT / LOAD GENERATOR
                              |
                    +---------+---------+
                    |                   |
                   REST                gRPC
                 HTTP/1.1             HTTP/2
                    |                   |
                    v                   v
              REST Gateway        gRPC Gateway
                    |                   |
                 HTTP/1.1             gRPC
                    |                   |
                    +---------+---------+
                              |
                              v
                         AI SERVICE
                              |
                    +---------+---------+
                    |                   |
               REST Adapter        gRPC Adapter
                    |                   |
                    +---------+---------+
                              |
                              v
                    Shared Inference Service
                              |
                              v
                       Image Preprocessing
                              |
                              v
                    Pretrained ResNet-50
                              |
                              v
                          Prediction

The REST and gRPC paths must converge into the same shared inference implementation.

---

# 4. REST Communication Path

The REST mode is:

Client
 -> REST Gateway
 -> REST AI Service
 -> Shared Inference Service
 -> Pretrained Model
 -> REST AI Service
 -> REST Gateway
 -> Client

Communication:

Client -> Gateway:
HTTP/1.1

Gateway -> AI Service:
HTTP/1.1

Image payloads should use an appropriate binary upload mechanism such as:

`multipart/form-data`

Original image content must not be resized, recompressed, or Base64 encoded unless technically unavoidable.

---

# 5. gRPC Communication Path

The gRPC mode is:

Client
 -> gRPC Gateway
 -> gRPC AI Service
 -> Shared Inference Service
 -> Pretrained Model
 -> gRPC AI Service
 -> gRPC Gateway
 -> Client

Communication:

Client -> Gateway:
gRPC over HTTP/2

Gateway -> AI Service:
gRPC over HTTP/2

Image binary data should be represented directly using Protobuf:

`bytes`

No Base64 conversion should be performed.

---

# 6. Technology Stack

## Gateway Service

- Go
- REST HTTP/1.1
- gRPC

## AI Service

- Python
- FastAPI
- PyTorch
- Hugging Face Transformers
- gRPC

## AI Model

Initial pretrained model:

`microsoft/resnet-50`

## Communication

- REST
- HTTP/1.1
- gRPC
- HTTP/2
- Protocol Buffers

## Infrastructure
<!-- Docker in WSL -->
- Docker
- Docker Compose

## Future Experimental Tools

Not part of the initial implementation phase:

- Apache JMeter
- Wireshark
- Docker resource monitoring / equivalent resource collection tooling

---

# 7. AI Model Design

The AI Service uses a real pretrained image classification model to provide a realistic AI inference workload.

Initial model:

`microsoft/resnet-50`

The model is NOT used to investigate:

- model accuracy
- model training
- transfer learning
- hyperparameter optimization
- architecture quality

No model training or fine-tuning is required.

The pretrained model exists as a controlled workload shared by REST and gRPC.

---

# 8. AI Service Design

The AI Service exposes:

1. REST interface
2. gRPC interface

Both must delegate to one shared inference implementation.

Conceptual design:

REST Adapter ───┐
                │
                ├── Shared Inference Service
                │            |
gRPC Adapter ───┘            v
                         Decode Images
                              |
                              v
                         Preprocess
                              |
                              v
                         ResNet-50
                              |
                              v
                         Prediction

The service must:

1. receive one or multiple image binary payloads
2. count images received
3. calculate total original image bytes received
4. decode images in memory
5. apply model preprocessing
6. execute pretrained inference
7. extract prediction results
8. return a small response

Images must not be permanently persisted.

---

# 9. Shared Inference Design

REST and gRPC must call the same shared inference function/service.

Conceptually:

predict(images)
    |
    +-- decode
    |
    +-- preprocess
    |
    +-- inference
    |
    +-- prediction extraction
    |
    +-- result

Protocol-specific adapters should convert incoming requests into the common internal representation before invoking this function.

---

# 10. AI Model Lifecycle

Model initialization occurs once during AI Service startup.

Required startup sequence:

AI Service Start
      |
      v
Load Image Processor
      |
      v
Load Pretrained Model
      |
      v
Set Evaluation Mode
      |
      v
Configure Inference Without Gradients
      |
      v
Warm-up
      |
      v
READY

Individual requests must NOT reload the model.

Individual requests must NOT download model weights.

Model download and startup initialization must not become part of future request-performance measurements.

---

# 11. Model Warm-Up

A deterministic warm-up should occur during AI Service startup.

Warm-up should:

1. use the same model
2. use the same preprocessing pipeline
3. execute before readiness
4. be independent of REST/gRPC

The exact warm-up procedure must be documented.

The service should only report ready after warm-up succeeds.

---

# 12. Multiple Image Processing

Experimental requests will later contain:

- 10 images
- 50 images
- 100 images

REST and gRPC must use the same processing strategy.

If batching is used, both protocols must use:

- same batch size
- same batching implementation

If sequential processing is selected, both must use sequential processing.

The strategy should prioritize:

- reproducibility
- implementation simplicity
- reasonable memory usage
- fairness

The chosen strategy must be documented.

---

# 13. Logical AI Response

REST and gRPC responses must contain equivalent logical information.

Example:

{
    "predictions": [
        {
            "index": 0,
            "class_id": 123,
            "label": "example"
        }
    ],
    "images_received": 10,
    "bytes_received": 1487293
}

The exact REST and Protobuf representations may differ because of protocol characteristics.

The logical information should remain equivalent.

The response should remain relatively small because the primary large payload under investigation is the image request payload.

---

# 14. Protocol Buffer Design

Create:

`proto/prediction.proto`

The schema should remain simple.

Conceptual messages:

## ImagePayload

Fields:

- filename
- content (`bytes`)

## PredictionRequest

Fields:

- repeated ImagePayload images

## Prediction

Fields:

- index
- class_id
- label

## PredictionResponse

Fields:

- repeated Prediction predictions
- images_received
- bytes_received

Use an appropriate integer type for byte counts.

Generated Go and Python protobuf/gRPC code must be reproducible.

---

# 15. Gateway Design

The Gateway Service is implemented in Go.

Its responsibility is communication forwarding.

REST:

Client
 -> REST Gateway
 -> REST AI Service
 -> REST Gateway
 -> Client

gRPC:

Client
 -> gRPC Gateway
 -> gRPC AI Service
 -> gRPC Gateway
 -> Client

The Gateway should:

- receive image payloads
- forward image payloads
- receive AI responses
- return responses to clients

The Gateway must NOT:

- perform ML inference
- preprocess images for AI
- permanently save images
- modify image content
- introduce unnecessary business logic

---

# 16. Dataset

The repository contains:

Vehicles/
├── Auto Rickshaws/
├── Bikes/
├── Cars/
├── Motorcycles/
├── Planes/
├── Ships/
└── Trains/

The directory contains JPG/PNG vehicle images.

These images serve as realistic binary payloads and AI inference inputs.

The original dataset must remain unchanged.

---

# 17. Dataset Inventory

A deterministic script should recursively scan:

`Vehicles/`

Supported extensions:

- `.jpg`
- `.jpeg`
- `.png`

Generate:

`experiment/manifests/inventory.csv`

Format:

path,category,size_bytes

Example:

Vehicles/Cars/example.jpg,Cars,152342

The inventory script must not modify dataset files.

Relative paths should be used where practical for portability.

---

# 18. Experimental Payloads

Three payload groups will be used.

## Small

- 10 images
- approximately 1.5 MB

## Medium

- 50 images
- approximately 7.5 MB

## Large

- 100 images
- approximately 15 MB

Actual byte sizes must be recorded.

The image count is fixed.

The target MB values are approximate.

---

# 19. Deterministic Manifests

Generate:

experiment/manifests/small.csv
experiment/manifests/medium.csv
experiment/manifests/large.csv

Each manifest references original files.

Do not copy images.

Selection must be deterministic and reproducible.

If randomness is required:

- use a fixed seed
- document the seed

For every manifest record:

- number of images
- exact total bytes
- approximate MB/MiB

The same manifests must be used for REST and gRPC.

---

# 20. Initial Project Structure

Target structure:

/
├── AGENTS.md
├── BLUEPRINT.md
├── README.md
├── .env.example
├── .gitignore
│
├── Vehicles/
│
├── gateway/
│   ├── cmd/
│   ├── internal/
│   │   ├── rest/
│   │   ├── grpc/
│   │   ├── client/
│   │   └── service/
│   ├── Dockerfile
│   └── go.mod
│
├── ai-service/
│   ├── app/
│   │   ├── main.py
│   │   ├── rest/
│   │   ├── grpc/
│   │   ├── inference/
│   │   └── config/
│   ├── Dockerfile
│   └── requirements.txt
│
├── proto/
│   └── prediction.proto
│
├── experiment/
│   ├── manifests/
│   ├── scripts/
│   └── README.md
│
├── results/
│   ├── raw/
│   │   ├── rest/
│   │   └── grpc/
│   ├── processed/
│   ├── network/
│   ├── resources/
│   └── charts/
│
└── docker-compose.yml

Minor adjustments are allowed when technically justified.

Avoid unnecessary complexity.

---

# 21. Configuration

Use environment variables.

Expected configurable values include:

- REST Gateway port
- gRPC Gateway port
- AI REST port
- AI gRPC port
- AI REST address
- AI gRPC address
- model identifier/path
- model cache location
- logging level

Example:

AI_MODEL=microsoft/resnet-50

Do not hard-code machine-specific IP addresses.

Do not introduce artificial AI delay.

Real image preprocessing and model inference provide the AI workload.

Provide:

`.env.example`

---

# 22. Docker Architecture

Gateway and AI Service should run using Docker / Docker Compose.

Conceptually:

HOST
 |
 | functional-test ports
 v
Gateway Container
 |
 | isolated Docker network
 v
AI Service Container

Do not add artificial CPU or memory limits during the initial implementation.

Assume CPU inference initially.

Only expose ports required for functional testing.

---

# 23. Health and Readiness

AI Service readiness requires:

- processor initialized
- model loaded
- model evaluation mode enabled
- warm-up completed

Gateway readiness should reasonably verify required service initialization/downstream availability.

Model download/startup time must not become part of request-performance measurements.

---

# 24. Diagnostic Timing

The shared AI implementation should internally record:

- preprocessing duration
- inference duration

Optionally:

- total AI processing duration

These are diagnostic measurements.

They should help distinguish AI computation from communication behavior during later analysis.

Do not generate conclusions from these metrics during initial implementation.

---

# 25. Results Organization

Prepare:

results/
├── raw/
│   ├── rest/
│   └── grpc/
├── processed/
├── network/
├── resources/
└── charts/

During implementation these directories should remain empty except for documentation or `.gitkeep` where necessary.

No benchmark data should be fabricated.

---

# 26. Development Phases

## Phase 1 — Experimental Testbed Implementation

Implement:

- project structure
- Go Gateway
- Python AI Service
- REST path
- gRPC path
- Protocol Buffers
- shared inference
- pretrained ResNet-50
- Docker environment
- dataset inventory
- deterministic manifests

No load testing.

---

## Phase 2 — Functional Validation

Validate:

REST:

Client
 -> Gateway
 -> AI Service
 -> Shared Inference
 -> ResNet-50
 -> Response

gRPC:

Client
 -> Gateway
 -> AI Service
 -> Shared Inference
 -> ResNet-50
 -> Response

Use identical input for equivalence testing.

Verify:

- same image count
- same original byte count
- same preprocessing
- same inference
- logically equivalent predictions
- no dataset modification
- no permanent upload persistence

---

## Phase 3 — Pilot Benchmark Preparation

Future work.

Expected components:

- Apache JMeter
- resource monitoring
- Wireshark
- benchmark configuration
- pilot scenario

Do not begin automatically.

---

## Phase 4 — Full Experimental Benchmark

Future experimental matrix:

Protocols:

- REST
- gRPC

Payloads:

- Small
- Medium
- Large

Concurrency levels:

- 10
- 25
- 50 virtual users / threads
(Calibrated for physical testbed hardware stability and memory constraints)

Base matrix:

2 protocols
× 3 payload sizes
× 3 concurrency levels
= 18 experimental conditions

The final repetition strategy must be defined before full benchmark execution.

---

# 27. Future Metrics

The full experiment will collect:

## Response Time

End-to-end request completion time.

## Throughput

Completed requests per unit time.

## Latency

Network/communication latency according to the finalized measurement procedure.

## Network Payload Size

Actual communication/network traffic according to the finalized capture methodology.

## CPU Utilization

Resource utilization during experiments.

## Memory Usage

Memory consumption during experiments.

## Diagnostic AI Timing

- preprocessing duration
- inference duration

---

# 28. Functional Validation Requirements

Before any load testing:

1. Build Gateway.
2. Build AI Service.
3. Generate protobuf code.
4. Build Docker images.
5. Start Docker Compose.
6. Verify AI model loading.
7. Verify warm-up.
8. Verify readiness.
9. Send one REST request.
10. Verify complete REST flow.
11. Send the exact same input through gRPC.
12. Verify complete gRPC flow.
13. Compare image count.
14. Compare original byte count.
15. Verify shared inference.
16. Verify logically equivalent prediction output.
17. Verify dataset integrity.

Only after functional equivalence is established should pilot benchmarking be considered.

---

# 29. Documentation Requirements

README.md should eventually document:

- research purpose
- architecture
- directory structure
- technology stack
- REST flow
- gRPC flow
- shared inference design
- pretrained model
- model lifecycle
- warm-up
- environment variables
- Docker commands
- dataset inventory generation
- manifest generation
- REST functional test
- gRPC functional test
- current limitations
- experimental fairness considerations

README is intended primarily for humans using or reviewing the repository.

`BLUEPRINT.md` remains the detailed experimental design reference.

`AGENTS.md` remains the coding-agent behavior and fairness rulebook.

---

# 30. Current Research Principle

The project should provide a realistic AI microservice workload without turning the research into a machine-learning model comparison.

Therefore:

- pretrained inference provides the AI workload
- AI model remains controlled
- dataset remains controlled
- application logic remains controlled
- communication protocol changes

The central experimental comparison remains:

REST HTTP/1.1

versus

gRPC HTTP/2 + Protocol Buffers