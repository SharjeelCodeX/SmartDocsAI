# SmartDocs AI

**OCR-Based Document Processing and Automation Platform**

SmartDocs AI is a cloud-deployed document processing platform that extracts information from digital and scanned documents, classifies documents, and processes uploads asynchronously using AWS services.

## Features

- Upload PDF, PNG, JPG and JPEG documents.
- Extract text from digital PDFs using PyPDF.
- Perform OCR on scanned documents using Tesseract.
- Convert scanned PDF pages using Poppler.
- Classify documents using keyword-based rules.
- Extract and validate document fields.
- Track processing status through a web dashboard.
- Flag documents requiring manual review.
- Process documents asynchronously using AWS SQS.
- Store documents in Amazon S3.
- Run API and background worker in separate Docker containers.

## Supported Document Types

- Invoice
- Receipt
- Resume
- Contract
- Bank Statement
- Maintenance Notice
- Assignment

## Architecture

```text
                User
                  |
                  v
          SmartDocs Dashboard
                  |
                  v
             FastAPI API
                  |
             +----+----+
             |         |
             v         v
          Amazon S3   Amazon SQS
             |         |
             |         v
             |    Background Worker
             |         |
             |         v
             |    OCR and Extraction
             |         |
             +----+----+
                  |
                  v
          Processing Results
                  |
                  v
             Dashboard
```

## Technology Stack

| Area               | Technologies              |
| ------------------ | ------------------------- |
| Backend            | Python, FastAPI           |
| Frontend           | HTML, CSS, JavaScript     |
| PDF Processing     | PyPDF, pdf2image, Poppler |
| OCR                | Tesseract, pytesseract    |
| Image Processing   | Pillow                    |
| Cloud              | AWS EC2, S3, SQS          |
| Containers         | Docker, Docker Compose    |
| CI/CD              | GitHub Actions            |
| Container Registry | GitHub Container Registry |
| Cloud SDK          | Boto3                     |

## AWS Infrastructure

- **EC2:** Hosts the application containers.
- **S3:** Stores uploaded documents.
- **SQS:** Queues document-processing jobs.
- **Dead Letter Queue:** Receives jobs that repeatedly fail.
- **IAM:** Provides AWS permissions to the application.

## Docker Architecture

The application runs in two separate containers:

1. `smartdocs-api` — handles HTTP requests, uploads and dashboard access.
2. `smartdocs-worker` — consumes queued jobs and processes documents asynchronously.

Persistent application data is stored outside the API container.

## CI/CD Pipeline

GitHub Actions automates:

1. Python dependency installation and syntax validation.
2. Docker image building.
3. Publishing the Docker image to GHCR.

**Current limitation:** Automatic deployment from GitHub Actions to AWS EC2 is deferred. Deployment to EC2 is not currently automated through OIDC/SSM.

## Local Development

Requirements:

- Python 3.12+
- Docker (optional)
- Tesseract OCR
- Poppler

Clone the repository:

```bash
git clone https://github.com/SharjeelCodeX/SmartDocsAI.git
cd SmartDocsAI
```

Create a virtual environment:

```bash
python -m venv .venv
```

Activate on Windows:

```cmd
.venv\Scripts\activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

Configure the required AWS settings and credentials for cloud-backed processing.

Start the API:

```bash
uvicorn api:app --host 127.0.0.1 --port 8000
```

Open:

- Dashboard: `http://127.0.0.1:8000/app`
- API documentation: `http://127.0.0.1:8000/docs`

## Deployment

The production application runs on an Ubuntu AWS EC2 instance using Docker Compose.

The API and worker use the published GHCR image. AWS S3 and SQS provide document storage and asynchronous processing.

The dashboard is currently accessible through an SSH tunnel when accessing the EC2 application privately.

## AI and Processing Approach

SmartDocs uses traditional OCR, rule-based classification, extraction and validation.

It does not currently integrate an LLM or generative AI model.

## Project Status

- [x] FastAPI application
- [x] Document upload and processing
- [x] OCR integration
- [x] Rule-based classification and extraction
- [x] AWS S3 integration
- [x] AWS SQS and DLQ integration
- [x] Docker API and worker containers
- [x] AWS EC2 deployment
- [x] GitHub Actions Python validation
- [x] Docker image publishing to GHCR
- [ ] Automated GitHub Actions deployment to EC2

## Repository

GitHub: [https://github.com/SharjeelCodeX/SmartDocsAI](https://github.com/SharjeelCodeX/SmartDocsAI)

---

**SmartDocs AI — Cloud-Based Document Processing and Automation.**
