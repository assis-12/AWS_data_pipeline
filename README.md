# 📊 Pipeline de Ingestão de Dados - API do IBGE na AWS

Este repositório contém o código e a infraestrutura para um pipeline de engenharia de dados focado na extração de dados da [API do IBGE](https://servicodados.ibge.gov.br/api/docs), com orquestração feita pelo **Apache Airflow** e execução de tarefas conteinerizadas utilizando o **Amazon ECS (Elastic Container Service)**.

## ⚙️ Arquitetura do Projeto

A arquitetura do pipeline foi desenhada para ser escalável, isolando o ambiente de execução da extração do ambiente de orquestração.

1. **Orquestração (Apache Airflow):** Uma DAG é acionada periodicamente (ex: diariamente, mensalmente).
2. **Execução (Amazon ECS - Fargate):** O Airflow utiliza o `EcsRunTaskOperator` para iniciar uma task no ECS.
3. **Extração (Container Python):** O container sobe, consome os dados da API do IBGE (ex: dados do IPCA, Censo, etc.), realiza transformações básicas e converte os dados.
4. **Armazenamento (Amazon S3):** O container salva os arquivos processados em um bucket no Amazon S3 (Data Lake - camada Bronze/Raw).

## 📝 Próximos Passos (To-Do)

- [ ] Implementar IaC (Infrastructure as Code) com Terraform para criação do Cluster ECS e Roles.
- [ ] Adicionar testes unitários para a extração (pytest).
- [ ] Configurar CI/CD com GitHub Actions para automatizar o push para o ECR.
- [ ] Criar camada Silver (transformação de dados) utilizando AWS Glue ou DBT.