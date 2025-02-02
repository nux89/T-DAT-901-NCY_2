FROM node:18-alpine

WORKDIR /app
# Installer curl 
RUN apk add --no-cache curl

COPY package*.json ./

RUN npm install

COPY . .

# RUN npm run build

ENV NUXT_HOST=0.0.0.0
# ENV NUXT_PORT=2345

EXPOSE 3001

CMD npm run dev
