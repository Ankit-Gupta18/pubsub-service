#!/bin/bash
# Setup script for Pub/Sub Service environment

echo "Setting up Pub/Sub Service environment..."

# Check if .env already exists
if [ -f .env ]; then
    echo "Warning: .env file already exists. Backing up to .env.backup"
    cp .env .env.backup
fi

# Copy template to .env
cp env.template .env

echo "✓ Created .env file from template"
echo ""
echo "IMPORTANT: Please edit .env file and set your X_API_KEY:"
echo "  nano .env"
echo "  # or"
echo "  vim .env"
echo ""
echo "Required changes:"
echo "  - Set X_API_KEY to a secure value"
echo "  - Adjust other settings as needed"
echo ""
echo "After editing .env, you can run:"
echo "  python run.py"
echo "  # or"
echo "  docker-compose up"
