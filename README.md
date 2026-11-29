# <img width="30px" height="50px" alt="favicon" src="https://github.com/user-attachments/assets/62eef76a-1c15-4154-bd24-cf97d63d6730" /> Sentinel

Fully custom scouting data processing, analytics, and display backend written in [flask](https://flask.palletsprojects.com/en/stable/) and packaged with [grafana](https://grafana.com) in [docker](https://www.docker.com).

[Full Sentinel Documentation](https://team4028.github.io/Sentinel/)

<details>
<summary>Diagram</summary>
  
![Obelisk.jpg](https://github.com/Team4028/Sentinel/blob/main/Obelisk.jpg)
</details>
<details>
  <summary>Doc Links</summary>
  - [Requirements/Spec sheet](https://github.com/Team4028/Sentinel/blob/main/Beak%20Squad%20Scouting%202026%20-%20Project%20Watchtower.md)
  - [Config Docs](https://github.com/Team4028/Sentinel/blob/main/config/config-scripting-docs.md)
  - [Grafana local setup](https://github.com/Team4028/Sentinel/blob/main/grafana-dashboard/grafana-import.md)
</details>


## Building

> **__NOTE:__**
>
> Sentinel is built on python **3.14** with the uv package manager

### Install dependencies
```sh
uv sync
```

### Run
```sh
uv run sentinel
```

### Build local docker images
```sh
docker compose --profile localbuild up
```
> **__NOTE:__**
>
> Building the docker images will require a .env file in the root directory, see the [example](./compose/.env)