# Website gateway for Kubernetes: static dashboard + authenticated /api proxy.
# The VPS keeps serving the same static files from the Cloudflare Worker.
# The stock entrypoint renders /etc/nginx/templates/**.template into conf.d.
FROM nginx:1.29.3-alpine
ENV NGINX_ENVSUBST_FILTER=HOSPITAL_
RUN rm /etc/nginx/conf.d/default.conf
COPY infra/deploy/nginx/hospital.conf.template /etc/nginx/templates/hospital.conf.template
COPY infra/deploy/nginx/hospital-proxy.conf.template /etc/nginx/templates/snippets/hospital-proxy.conf.template
COPY infra/deploy/nginx/hospital-headers.conf /etc/nginx/hospital-headers.conf
COPY dashboard/hospital/static /usr/share/nginx/html
