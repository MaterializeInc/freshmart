FROM node:26.13.1-slim@sha256:abe7e5a82b61a8ef67b315b85497c9e65173387ccf2f4a029248184b8e020be5

WORKDIR /usr/src/app

COPY package.json package-lock.json ./
RUN npm install --force && mv node_modules ../

COPY . .

CMD ["npm", "run", "dev"]
