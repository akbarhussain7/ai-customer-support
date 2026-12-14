pipeline {
    agent any

    options {
        timestamps()
        disableConcurrentBuilds()
    }

    parameters {
        booleanParam(
            name: 'DEPLOY',
            defaultValue: true,
            description: 'Deploy to the GCP VM after CI tests and Docker build pass'
        )
    }

    environment {
        DEPLOY_HOST = '136.115.137.168'
        DEPLOY_USER = 'deploy'
        APP_DIR     = '/home/deploy/ai-customer-support'
        UV_CACHE_DIR = "${WORKSPACE}/.uv-cache"
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
            }
        }

        stage('Test (Pytest)') {
            environment {
                GOOGLE_CLIENT_ID     = 'test-client-id'
                GOOGLE_CLIENT_SECRET = 'test-client-secret'
                GOOGLE_REFRESH_TOKEN = 'test-refresh-token'
                DATABASE_URL         = 'postgresql://test:test@localhost:5432/test'
                ANTHROPIC_API_KEY    = 'test-anthropic-key'
            }
            steps {
                sh 'uv sync --frozen'
                sh 'uv run pytest -v'
            }
        }

        stage('Validate & Build Docker') {
            steps {
                script {
                    try {
                        sh 'cp .env.example .env'
                        sh 'docker compose config --quiet'
                    } finally {
                        sh 'rm -f .env'
                    }
                    try {
                        sh "docker build -t ai-customer-support:ci-${env.BUILD_NUMBER} ."
                    } finally {
                        sh "docker rmi ai-customer-support:ci-${env.BUILD_NUMBER} || true"
                    }
                }
            }
        }

        stage('Deploy to GCP VM') {
            when {
                expression { return params.DEPLOY }
            }
            steps {
                script {
                    def targetBranch = (env.BRANCH_NAME ?: env.GIT_BRANCH ?: 'main').replaceFirst('^origin/', '')
                    sshagent(credentials: ['gcp-support-ssh']) {
                        sh """
                            ssh -o StrictHostKeyChecking=accept-new ${DEPLOY_USER}@${DEPLOY_HOST} '
                                set -e
                                cd ${APP_DIR}
                                git fetch origin
                                git checkout ${targetBranch}
                                git pull origin ${targetBranch}
                                docker compose up -d --build
                                docker compose ps
                                for i in \$(seq 1 15); do
                                    if curl -fsS http://127.0.0.1:8000/health; then
                                        echo ""
                                        echo "Deployment healthy!"
                                        exit 0
                                    fi
                                    sleep 2
                                done
                                echo "Health check failed" >&2
                                docker compose logs --tail=50 app
                                exit 1
                            '
                        """
                    }
                }
            }
        }
    }

    post {
        always {
            sh 'rm -rf .uv-cache .pytest_cache || true'
        }
    }
}
