// DistributedKV CI pipeline (declarative). Jenkins is the only CI system for
// this repository; there are intentionally no GitHub Actions workflows.
// Every stage calls scripts that can also be run locally (scripts/ci/*).
pipeline {
  agent any
  options {
    disableConcurrentBuilds()
    timeout(time: 60, unit: 'MINUTES')
    buildDiscarder(logRotator(numToKeepStr: '20', artifactNumToKeepStr: '5'))
    timestamps()
  }
  parameters {
    booleanParam(name: 'RUN_EXTENDED_FUZZ', defaultValue: false, description: 'Run bounded extended fuzzing (~10 min)')
    booleanParam(name: 'RUN_CHAOS', defaultValue: false, description: 'Run extended randomized simulation schedules')
    booleanParam(name: 'RUN_BENCHMARKS', defaultValue: false, description: 'Run the small benchmark profile')
    booleanParam(name: 'RUN_RENDER_DOCS', defaultValue: false, description: 'Re-render README graphics from traces')
    booleanParam(name: 'RUN_DOCKER', defaultValue: false, description: 'Build the container image and Compose smoke test')
    booleanParam(name: 'RUN_K8S', defaultValue: false, description: 'helm lint / helm template')
  }
  environment {
    GOTOOLCHAIN = 'local'
    GOFLAGS = '-mod=readonly'
  }
  stages {
    stage('Environment') {
      steps {
        sh 'go version && go env GOOS GOARCH CGO_ENABLED'
        sh 'go mod verify'
      }
    }
    stage('Format and static analysis') {
      steps {
        sh 'test -z "$(gofmt -l .)" || (gofmt -l . && exit 1)'
        sh 'go vet ./...'
      }
    }
    stage('Unit tests') {
      steps {
        sh 'go test -count=1 -coverprofile=coverage.out ./... | tee unit-tests.log'
        sh 'go tool cover -func=coverage.out | tail -1'
      }
    }
  }
  post {
    always {
      archiveArtifacts artifacts: 'unit-tests.log,coverage.out', allowEmptyArchive: true
    }
  }
}
