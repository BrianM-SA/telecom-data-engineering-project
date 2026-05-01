#!/bin/bash

# Ensure Debezium API is available
echo "Waiting for Debezium to be ready..."
while [[ "$(curl -s -o /dev/null -w ''%{http_code}'' http://localhost:8083/)" != "200" ]]; do
  sleep 2
done
echo "Debezium is ready!"

# Register the connector
echo "Registering CRM connector..."
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  localhost:8083/connectors/ -d @crm_connector.json

echo -e "\nConnector registration complete!"
