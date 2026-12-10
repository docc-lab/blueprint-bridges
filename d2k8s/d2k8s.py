#!/usr/bin/env python3

import os, time
import sys
import yaml
import subprocess
import re
from pathlib import Path
import glob
import argparse

IMAGE_TAG = os.environ.get("IMAGE_TAG") or time.strftime("v%Y%m%d-%H%M%S")

def parse_docker_compose(docker_compose_path):
    """Parse docker-compose file to get service definitions."""
    with open(docker_compose_path, 'r') as f:
        compose_data = yaml.safe_load(f)
    return compose_data.get('services', {})

def run_kompose(docker_compose_path, output_dir=None):
    """Run kompose convert on the docker-compose file."""
    original_dir = os.getcwd()
    try:
        abs_path = os.path.abspath(docker_compose_path)
        abs_output_dir = os.path.abspath(output_dir) if output_dir else None
        print(f"[DEBUG] CWD before Kompose: {os.getcwd()}")
        print(f"[DEBUG] Docker Compose path: {abs_path}")
        os.chdir(os.path.dirname(abs_path))
        print(f"[DEBUG] CWD after chdir: {os.getcwd()}")
        cmd = ['kompose', 'convert', '-f', os.path.basename(abs_path)]
        if output_dir:
            os.makedirs(abs_output_dir, exist_ok=True)
            cmd.extend(['-o', abs_output_dir])
        print(f"[DEBUG] Running Kompose command: {' '.join(cmd)}")
        result = subprocess.run(cmd, capture_output=True, text=True)
        print(f"[DEBUG] Kompose stdout: {result.stdout}")
        if result.stderr:
            print(f"[DEBUG] Kompose stderr: {result.stderr}", file=sys.stderr)
        if result.returncode != 0:
            print(f"Error running kompose: {result.stderr}", file=sys.stderr)
            sys.exit(1)
        return result.stdout
    except Exception as e:
        print(f"[DEBUG] Exception in run_kompose: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        os.chdir(original_dir)
        print(f"[DEBUG] CWD in finally: {os.getcwd()}")

def image_reference(service_name, service, registry):
    """Use the same destination for image pushes and generated manifests."""
    image = service.get("image", service_name)
    if "build" in service:
        name = image.rsplit("/", 1)[-1].split(":", 1)[0].replace("_", "-")
        return f"{registry}/{name}:{IMAGE_TAG}"
    if image.startswith(registry + "/"):
        return image
    if "@" in image:
        name, digest = image.split("@", 1)
        tag = digest.replace(":", "-")
    elif ":" in image.rsplit("/", 1)[-1]:
        name, tag = image.rsplit(":", 1)
    else:
        name, tag = image, "latest"
    return f"{registry}/{name.replace('/', '-').replace('_', '-').replace(':', '-')}:{tag}"


def update_image_references(output_dir, registry_url, services):
    images = {name.replace("_", "-"): image_reference(name, service, registry_url)
              for name, service in services.items()}
    for yaml_file in Path(output_dir).glob("*.yaml"):
        with yaml_file.open() as f:
            doc = yaml.safe_load(f)
        if not doc or doc.get("kind") not in ("Deployment", "DaemonSet", "StatefulSet"):
            continue
        name = doc["metadata"]["name"]
        if name not in images:
            raise ValueError(f"no Compose service matches generated workload {name}")
        for container in doc["spec"]["template"]["spec"]["containers"]:
            container["image"] = images[name]
        with yaml_file.open("w") as f:
            yaml.safe_dump(doc, f, sort_keys=False)


def build_and_push_images(services, registry_url, docker_compose_dir, selected_services=None):
    """Fail immediately if any build, pull, tag, or push fails."""
    selected = set(selected_services or (name.replace("_", "-") for name in services))
    unknown = selected - {name.replace("_", "-") for name in services}
    if unknown:
        raise ValueError(f"unknown services: {', '.join(sorted(unknown))}")
    done = set()
    for name, service in services.items():
        if name.replace("_", "-") not in selected:
            continue
        image = image_reference(name, service, registry_url)
        if image in done:
            continue
        if "build" in service:
            build = service["build"]
            if isinstance(build, str):
                build = {"context": build}
            context = Path(build.get("context", "."))
            command = ["docker", "build", "-t", image, "-f",
                       str(context / build.get("dockerfile", "Dockerfile"))]
            args = build.get("args", {})
            if isinstance(args, dict):
                args = [key if value is None else f"{key}={value}" for key, value in args.items()]
            for arg in args:
                command += ["--build-arg", str(arg)]
            command.append(str(context))
            subprocess.run(command, cwd=docker_compose_dir, check=True)
        else:
            upstream = service.get("image")
            if not upstream:
                raise ValueError(f"{name}: neither build nor image specified")
            if upstream == image:
                continue
            subprocess.run(["docker", "pull", upstream], check=True)
            subprocess.run(["docker", "tag", upstream, image], check=True)
        subprocess.run(["docker", "push", image], check=True)
        done.add(image)


def convert_underscores_to_dashes(yaml_content):
    """Convert underscores to dashes in Kubernetes resource names."""
    # Load the YAML content
    docs = list(yaml.safe_load_all(yaml_content))
    
    for doc in docs:
        if 'metadata' in doc and 'name' in doc['metadata']:
            doc['metadata']['name'] = doc['metadata']['name'].replace('_', '-')
        
        # Handle service names in selectors
        if 'spec' in doc and 'selector' in doc['spec']:
            if 'matchLabels' in doc['spec']['selector']:
                for key in list(doc['spec']['selector']['matchLabels'].keys()):
                    new_key = key.replace('_', '-')
                    if new_key != key:
                        doc['spec']['selector']['matchLabels'][new_key] = doc['spec']['selector']['matchLabels'].pop(key)
        
        # Handle service names in the service files
        if 'kind' in doc and doc['kind'] == 'Service':
            if 'metadata' in doc and 'name' in doc['metadata']:
                doc['metadata']['name'] = doc['metadata']['name'].replace('_', '-')
        
        # Handle hostname in pod spec
        if 'spec' in doc and 'template' in doc['spec']:
            template = doc['spec']['template']
            if 'spec' in template:
                if 'hostname' in template['spec']:
                    template['spec']['hostname'] = template['spec']['hostname'].replace('_', '-')
                
                # Handle environment variables
                if 'containers' in template['spec']:
                    for container in template['spec']['containers']:
                        if 'env' in container:
                            for env in container['env']:
                                if 'value' in env:
                                    # Replace underscores with dashes in environment variable values
                                    env['value'] = env['value'].replace('_', '-')
    
    # Convert back to YAML
    return yaml.dump_all(docs)

def convert_to_daemonset(yaml_content):
    """Convert a Deployment to a DaemonSet."""
    # Load the YAML content
    doc = yaml.safe_load(yaml_content)
    
    if doc.get('kind') == 'Deployment':
        # Change kind to DaemonSet
        doc['kind'] = 'DaemonSet'
        
        # Remove deployment-specific fields
        if 'spec' in doc:
            if 'replicas' in doc['spec']:
                del doc['spec']['replicas']
            if 'strategy' in doc['spec']:
                del doc['spec']['strategy']
    
    return yaml.dump(doc)

def update_service_for_daemon(service_content):
    """Update a Service to use internalTrafficPolicy: Local for DaemonSet services."""
    doc = yaml.safe_load(service_content)
    
    if doc.get('kind') == 'Service':
        # Set internalTrafficPolicy to Local to ensure requests only go to pods on the same node
        if 'spec' not in doc:
            doc['spec'] = {}
        doc['spec']['internalTrafficPolicy'] = 'Local'
    
    return yaml.dump(doc)

def process_output_files(output_dir, daemon_services=None, no_local_policy=None):
    """Process all YAML files in the output directory.

    Services in `daemon_services` are converted Deployment → DaemonSet AND
    by default get `internalTrafficPolicy: Local` on their Service object.
    Services additionally listed in `no_local_policy` are still converted
    to DaemonSets but skip the internalTrafficPolicy=Local write, leaving
    them with the cluster-wide routing default (Cluster).
    """
    if daemon_services is None:
        daemon_services = []
    if no_local_policy is None:
        no_local_policy = []
    
    # First, collect all files that need processing
    yaml_files = list(Path(output_dir).glob('*.yaml'))
    print(f"[DEBUG] Found {len(yaml_files)} YAML files to process")
    
    # Track files that need to be renamed and files to be removed
    files_to_rename = []
    files_to_remove = []
    
    # Process content of all files
    for yaml_file in yaml_files:
        print(f"[DEBUG] Processing file: {yaml_file}")
        with open(yaml_file, 'r') as f:
            content = f.read()
        
        # Convert underscores to dashes
        modified_content = convert_underscores_to_dashes(content)
        
        # If this is a deployment for a service that should be a daemonset, convert it
        if yaml_file.name.endswith('-deployment.yaml'):
            service_name = yaml_file.name.replace('-deployment.yaml', '')
            if service_name in daemon_services:
                print(f"[INFO] Converting {service_name} to DaemonSet")
                modified_content = convert_to_daemonset(modified_content)
                # Mark the original deployment file for removal
                files_to_remove.append(yaml_file)
                # Create the daemonset file with the converted content
                daemonset_name = yaml_file.name.replace('deployment', 'daemonset')
                daemonset_path = yaml_file.parent / daemonset_name
                with open(daemonset_path, 'w') as f:
                    f.write(modified_content)
                print(f"[INFO] Created DaemonSet file: {daemonset_path}")
                
                # Mark this service for later update (after renaming)
                files_to_remove.append(yaml_file)
                
                continue  # Skip writing back to the original deployment file
        
        # Write back to the same file (only for non-daemonset conversions)
        with open(yaml_file, 'w') as f:
            f.write(modified_content)
    
    # Remove the original deployment files that were converted to daemonsets
    for file_to_remove in files_to_remove:
        print(f"[INFO] Removing original deployment file: {file_to_remove}")
        try:
            file_to_remove.unlink()
        except Exception as e:
            print(f"[DEBUG] Error removing {file_to_remove}: {e}")
    
    # Now handle renaming of remaining files (convert underscores to dashes)
    yaml_files = list(Path(output_dir).glob('*.yaml'))  # Refresh the file list
    for yaml_file in yaml_files:
        if '_' in yaml_file.name:
            new_name = yaml_file.name.replace('_', '-')
            new_path = yaml_file.parent / new_name
            print(f"[DEBUG] Renaming {yaml_file} -> {new_path}")
            try:
                yaml_file.rename(new_path)
                print(f"[DEBUG] Successfully renamed {yaml_file} to {new_path}")
            except Exception as e:
                print(f"[DEBUG] Error renaming {yaml_file}: {e}")
    
    # Force a directory refresh
    print(f"[DEBUG] Final directory contents:")
    for f in Path(output_dir).glob('*.yaml'):
        print(f"  - {f}")
    
    # Now update service files for DaemonSet services (after renaming)
    skip_set = set(no_local_policy)
    for service_name in daemon_services:
        if service_name in skip_set:
            print(f"[INFO] Skipping internalTrafficPolicy: Local for {service_name} (per --no-local-policy)")
            continue
        service_file = Path(output_dir) / f"{service_name}-service.yaml"
        if service_file.exists():
            print(f"[INFO] Updating service {service_name} to use internalTrafficPolicy: Local")
            with open(service_file, 'r') as f:
                service_content = f.read()
            updated_service_content = update_service_for_daemon(service_content)
            with open(service_file, 'w') as f:
                f.write(updated_service_content)
        else:
            print(f"[WARNING] Service file {service_file} not found for DaemonSet {service_name}")

def main():
    parser = argparse.ArgumentParser(description='Convert Docker Compose to Kubernetes manifests and build/push Docker images')
    parser.add_argument('docker_compose_file', help='Path to the Docker Compose file')
    parser.add_argument('output_dir', help='Output directory for Kubernetes manifests')
    parser.add_argument('--registry', help='Docker registry URL (e.g., localhost:5000)', required=True)
    build_mode = parser.add_mutually_exclusive_group()
    build_mode.add_argument('--skip-build', action='store_true', help='Skip building and pushing Docker images')
    build_mode.add_argument('--build-only', action='store_true', help='Only build and push Docker images; skip kompose conversion and manifest generation (k8s manifests left untouched)')
    parser.add_argument('--daemon-services', help='Comma-separated list of services to convert to DaemonSets')
    parser.add_argument('--no-local-policy',
                        help='Comma-separated list of daemonset services that should NOT get '
                             'internalTrafficPolicy: Local on their Service (default: every '
                             'service in --daemon-services gets it).')
    parser.add_argument('--services', help='Comma-separated list of services to build (if not specified, all services will be built)')

    args = parser.parse_args()
    
    if not os.path.exists(args.docker_compose_file):
        print(f"Error: {args.docker_compose_file} does not exist", file=sys.stderr)
        sys.exit(1)
    
    # Kompose normalizes service names by replacing underscores with dashes
    # (e.g. otelcol_v_ctr -> otelcol-v-ctr) in every generated k8s manifest
    # filename and metadata.name. Internally we always work in the hyphenated
    # form so name lookups against the kompose output match. Users can pass
    # either form on the CLI; we normalize on entry.
    def _norm(s):
        return s.strip().replace('_', '-')

    # Parse daemon services if provided
    daemon_services = []
    if args.daemon_services:
        daemon_services = [_norm(s) for s in args.daemon_services.split(',')]
        print(f"[INFO] Services to be converted to DaemonSets: {daemon_services}")

    # Parse the opt-out list for internalTrafficPolicy: Local
    no_local_policy = []
    if args.no_local_policy:
        no_local_policy = [_norm(s) for s in args.no_local_policy.split(',')]
        # Sanity warning if any of these aren't also daemonsets — the flag is
        # a no-op for non-daemon services since we only touch Service files
        # for daemon-services anyway.
        stray = [s for s in no_local_policy if s not in daemon_services]
        if stray:
            print(f"[WARNING] --no-local-policy entries not in --daemon-services (no effect): {stray}")
        print(f"[INFO] DaemonSet services opting OUT of internalTrafficPolicy: Local: {no_local_policy}")

    # Parse selected services if provided
    selected_services = None
    if args.services:
        selected_services = [_norm(s) for s in args.services.split(',')]
        print(f"[INFO] Services to be built: {selected_services}")

    # Steps 1-3: kompose conversion + manifest processing (skipped with --build-only,
    # which leaves any existing k8s manifests in output_dir untouched).
    if args.build_only:
        print("[INFO] --build-only: skipping kompose conversion + manifest generation")
    else:
        # Step 1: Run kompose conversion
        print("[INFO] Step 1: Converting docker-compose to Kubernetes manifests")
        k8s_manifests = run_kompose(args.docker_compose_file, args.output_dir)

        # Step 2: Update image references in the generated manifests
        print("[INFO] Step 2: Updating image references in Kubernetes manifests")
        update_image_references(args.output_dir, args.registry, parse_docker_compose(args.docker_compose_file))

        # Step 3: Process the manifests (convert underscores to dashes, etc.)
        print("[INFO] Step 3: Processing Kubernetes manifests")
        process_output_files(args.output_dir, daemon_services, no_local_policy)

    # Step 4: Build and push Docker images if not skipped
    if not args.skip_build:
        print("[INFO] Step 4: Building and pushing Docker images")
        services = parse_docker_compose(args.docker_compose_file)
        docker_compose_dir = os.path.dirname(os.path.abspath(args.docker_compose_file))
        build_and_push_images(services, args.registry, docker_compose_dir, selected_services)
    
    if args.build_only:
        print("[INFO] Images built and pushed successfully; existing manifests preserved")
    else:
        print(f"[INFO] Kubernetes manifests have been written to {args.output_dir}")

if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"ERROR: {error}")
