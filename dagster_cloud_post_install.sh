#!/bin/bash
set -ex

apt-get update
apt-get install -y \
  wget gnupg unzip curl \
  libnss3 libxss1 libasound2 libatk1.0-0 libatk-bridge2.0-0 libc6 \
  libcairo2 libcups2 libdbus-1-3 libexpat1 libfontconfig1 \
  libgcc1 libglib2.0-0 libgtk-3-0 libnspr4 libpango-1.0-0 \
  libpangocairo-1.0-0 libstdc++6 libx11-6 libxcomposite1 \
  libxdamage1 libxext6 libxfixes3 libxrandr2 xdg-utils fonts-liberation

CHROME_VERSION="146.0.7680.153"

curl -fsSL -o chrome-linux64.zip \
  "https://storage.googleapis.com/chrome-for-testing-public/${CHROME_VERSION}/linux64/chrome-linux64.zip"
unzip chrome-linux64.zip
mv chrome-linux64 /opt/chrome
ln -sf /opt/chrome/chrome /usr/bin/google-chrome
ln -sf /opt/chrome/chrome /usr/local/bin/google-chrome
chmod +x /usr/bin/google-chrome
rm -rf chrome-linux64 chrome-linux64.zip

curl -fL -o chromedriver-linux64.zip \
  "https://storage.googleapis.com/chrome-for-testing-public/${CHROME_VERSION}/linux64/chromedriver-linux64.zip"
unzip chromedriver-linux64.zip
mv chromedriver-linux64/chromedriver /usr/local/bin/chromedriver
chmod +x /usr/local/bin/chromedriver
rm -rf chromedriver-linux64 chromedriver-linux64.zip

google-chrome --version
chromedriver --version
