from __future__ import annotations
import base64
from datetime import date
import logging
import os
import time
from typing import Callable

from . import datasources
import re
import requests
from ...apputils import Supplier, exception_format, invert_jeson,  PathUtils
from sentinel import apputils

logger = logging.getLogger(__name__)

class TBADataSource:

    tba_key: str

    class TBAScheduleSupplier(datasources.ScheduleSupplier):
        
        tba_key: Supplier[str]

        def __init__(self, tba_key: Supplier[str]) -> None:
            super().__init__()
            self.tba_key = tba_key

        @staticmethod
        def schedule_sorter(match_key: str) -> "sorted.SupportsRichComparison":
            key = match_key.split('_', 1)[1]
            order = {"qm": 0, "sf": 1, "f": 2}

            if key.startswith("qm"):
                x = int(key[2:])
                return (order["qm"], x, 0)
            else:
                m = re.match(r"(sf|f)(\d+)m(\d+)", key)
                if m:
                    prefix, round, idx = m.groups()
                    return (order[prefix], int(round), int(idx))
                else:
                    return (99, 0, 0)

        def get_event_matches(self, event_key: str) -> list[datasources.ScheduleMatch]:
            if (not apputils.tba_health()) or (self.tba_key == None or self.tba_key.strip() == ""):
                raise Exception("Error: no wifi or tba cache or invalid api key")
            
            logger.info(
                f"Fetch: https://www.thebluealliance.com/api/v3/event/{event_key}/matches"
            )
            schedJson = requests.get(
                f"https://www.thebluealliance.com/api/v3/event/{event_key}/matches",
                timeout=20,
                headers={"X-TBA-Auth-Key": self.tba_key()},
            ).json()
            return [
                datasources.ScheduleMatch(
                    x["key"],
                    list(map(lambda team: int(team.removeprefix("frc")), x["alliances"]["blue"]["team_keys"])),
                    list(map(lambda team: int(team.removeprefix("frc")), x["alliances"]["red"]["team_keys"])))
                for x in schedJson
            ]


    class TBARankSupplier(datasources.RankSupplier):
        tba_key: Supplier[str]

        def __init__(self, tba_key: Supplier[str]) -> None:
            super().__init__()
            self.tba_key = tba_key

        def get_event_ranks(self, event_key: str, teams: list[int]) -> dict[int, datasources.TeamRank]:
            try:
                if apputils.tba_health() and not (
                    self.tba_key == None or self.tba_key.strip() == ""
                ):  # prioritize live fetch for ranks because they update quickly
                    logger.info(
                        f"Fetch: https://www.thebluealliance.com/api/v3/event/{event_key}/rankings"
                    )
                    ranks = requests.get(
                        f"https://www.thebluealliance.com/api/v3/event/{event_key}/rankings",
                        timeout=20,
                        headers={"X-TBA-Auth-Key": self.tba_key()},
                    ).json()
                else:
                    logger.error("Error: no wifi or tba cache or invalid api key")
                    return {}
        
                return dict(
                    map(
                        lambda x: (
                            x,
                            next(iter([
                                datasources.TeamRank(t["rank"], t["sort_orders"][0])
                                for t in ranks["rankings"]
                                if t["team_key"] == f"frc{x}"
                            ]), datasources.TeamRank(0, 0.0)),
                        ),
                        teams,
                    )
                )
            except Exception as e:
                logger.error(exception_format(e))
                return {}

    class TBATeamSupplier(datasources.TeamDataSupplier):

        tba_key: Supplier[str]

        def __init__(self, tba_key: Supplier[str]) -> None:
            super().__init__()
            self.tba_key = tba_key

        def get_teams_and_team_info(self, event_key: str) -> dict[int, datasources.TeamData]:
            if (not apputils.tba_health()) or (self.tba_key == None or self.tba_key.strip() == ""):
                raise Exception("Error: no wifi or tba cache or invalid api key")
            logger.info(
                f"Fetch: https://www.thebluealliance.com/api/v3/event/{event_key}/teams"
            )
            teamJSON = requests.get(
                f"https://www.thebluealliance.com/api/v3/event/{event_key}/teams",
                timeout=20,
                headers={"X-TBA-Auth-Key": self.tba_key()},
            ).json()
            team_info = {
                x["team_number"]: datasources.TeamData(
                    x["country"],
                    x["state_prov"],
                    x["city"],
                    x["nickname"], # x["name"] is used for sponsors
                    x["school_name"],
                    x["rookie_year"],
                    x["postal_code"], # ???
                    x["website"]
                ) for x in teamJSON
            }
            return team_info

    class TbaPastOprSupplier(datasources.EstimatedScorePastSupplier):
        tba_key: Supplier[str]

        def __init__(self, tba_key: Supplier[str]) -> None:
            super().__init__()
            self.tba_key = tba_key

        def get_estimated_scores(self, event_key: str, year: int, teams: list[int]) -> dict[int, float]:
            """returns a dictionary of each team to their cooresponding opr at their last competition"""
            oprs = {}
            try:
            
                if (
                    apputils.tba_health()
                    and not (self.tba_key == None or self.tba_key.strip() == "")
                ):
                    for team in teams:
                        opr = 0.0
                        logger.info(
                            f"Fetch: https://www.thebluealliance.com/api/v3/team/frc{team}/events/{year}"
                        )
                        events = requests.get(
                            f"https://www.thebluealliance.com/api/v3/team/frc{team}/events/{year}",
                            timeout=20,
                            headers={"X-TBA-Auth-Key": self.tba_key()},
                        ).json()  # get events that team was in
                        curr_date = date.today().strftime("%Y-%m-%d")
                        latest_not_over = "0000-00-00"
                        latest_no_event = None
                        for event in events:
                            if (
                                event["start_date"] < curr_date
                                and event["key"] != event_key
                                and event["start_date"] > latest_not_over
                                and not (event["event_type"] in [4, 99])
                            ):  # 99 => offseason, 4 => einstein
                                latest_not_over = event["start_date"]
                                latest_no_event = event
                        if latest_no_event:
                            logger.info(
                                f"Fetch: https://www.thebluealliance.com/api/v3/event/{latest_no_event["key"]}/oprs"
                            )
                            try:
                                opr = float(
                                    requests.get(
                                        f"https://www.thebluealliance.com/api/v3/event/{latest_no_event["key"]}/oprs",
                                        timeout=20,
                                        headers={"X-TBA-Auth-Key": self.tba_key()},
                                    ).json()["oprs"][f"frc{team}"]
                                )  # get the teams opr from that event
                            except KeyError:
                                opr = 0.0
                        oprs |= {int(team): round(opr, 1)}
                else:
                    logger.error("Error: no wifi or tba cache or invalid api key")
                    return {}
                return oprs
            except Exception as e:
                logger.error(exception_format(e))
                return {}

    class TBAEventOprSupplier(datasources.CurrentEstimatedScoreSupplier):
        tba_key: Supplier[str]

        def __init__(self, tba_key: Supplier[str]) -> None:
            super().__init__()
            self.tba_key = tba_key

        def get_event_oprs(self, event_key: str) -> dict[int, float]:
            oprs = {}
            try:
                if apputils.tba_health() and not (self.tba_key == None or self.tba_key.strip() == ""):
                    logger.info(
                        f"Fetch https://www.thebluealliance.com/api/v3/event/{event_key}/oprs"
                    )
                    fetch_oprs = requests.get(
                        f"https://www.thebluealliance.com/api/v3/event/{event_key}/oprs",
                        timeout=20,
                        headers={"X-TBA-Auth-Key": self.tba_key()},
                    ).json()
                    if "oprs" in fetch_oprs:
                        for x, y in fetch_oprs["oprs"].items():
                            oprs |= {int(x.removeprefix("frc")): round(float(y), 1)}
                else:
                    logger.error("Error: no wifi or tba cache or invalid api key")
                    return {}
                return oprs
            except Exception as e:
                logger.error(exception_format(e))
                return {}

    class TBACOPRSupplier(datasources.ComponentOPRSupplier):
        tba_key: Supplier[str]

        def __init__(self, tba_key: Supplier[str]) -> None:
            super().__init__()
            self.tba_key = tba_key

        def get_coprs(self, event_key: str, copr_keys) -> dict[int, datasources.COPRS]:
            coprs = {}
            try:
                if apputils.tba_health() and not (self.tba_key == None or self.tba_key.strip() == ""):
                    logger.info(
                        f"Fetch https://www.thebluealliance.com/api/v3/event/{event_key}/coprs"
                    )
                    coprs = requests.get(
                        f"https://www.thebluealliance.com/api/v3/event/{event_key}/coprs",
                        timeout=20,
                        headers={"X-TBA-Auth-Key": self.tba_key()},
                    ).json()
                    coprs = invert_jeson(coprs)
                    for team in list(coprs.keys()):
                        coprs[int(team.removeprefix("frc"))] = coprs.pop(team)
                    for team in list(coprs.keys()):
                        for cop in list(coprs[team].keys()):
                            if cop not in copr_keys:
                                del coprs[team][cop]
                            else:
                                coprs[team][cop] = round(coprs[team][cop], 1)
                else:
                    logger.error("Error: no wifi or tba cache or invalid api key")
                    return {}
                return coprs
            except Exception as e:
                logger.error(exception_format(e))
                return {}

    class TBARobotImageLoader(datasources.RobotImageLoader):
        tba_key: Supplier[str]
        def __init__(self, tba_key: Supplier[str]) -> None:
            super().__init__()
            self.tba_key = tba_key

        def load_robot_images(self, year: int, team_list: list[int]) -> None:
            for team in team_list:
                logger.info(
                    f"Fetch: https://www.thebluealliance.com/api/v3/team/frc{team}/media/{year}"
                )
                pics = requests.get(
                    f"https://www.thebluealliance.com/api/v3/team/frc{team}/media/{year}",
                    timeout=20,
                    headers={"X-TBA-Auth-Key": self.tba_key()},
                ).json()
                for i, pic in enumerate(pics):
                    output_image_name = PathUtils.relative_to_origin("photos", f"{team}-tba-{i}")
                    if pic["type"] in ["avatar", "instagram-image"] or os.path.exists(f"{output_image_name}.png") or os.path.exists(f"{output_image_name}.jpeg"): continue
                    if "details" in pic and "image_url" in pic["details"] and pic["details"]["image_url"] is not None:
                        img_src = pic["details"]["image_url"]
                        output_image_name = output_image_name.with_suffix(os.path.splitext(img_src)[1])
                        try:
                            logger.info(f"Fetch: {img_src}")
                            response = requests.get(img_src, timeout=5, headers={
                                "User-Agent": "curl/7.88.1", # pretend to be curl to avoid 429
                                "Accept": "*/*"
                            }, allow_redirects=False)
                            response.raise_for_status()
                        except requests.exceptions.HTTPError as e:
                            logger.info(f"Error downloading image: {e}")
                            continue
                        with open(output_image_name, "wb") as w:
                            for chunk in response.iter_content(chunk_size=8192):
                                w.write(chunk)
                        logger.info(f"Downloaded image {output_image_name} from {img_src}")
                    elif pic["direct_url"].strip():
                        img_src = pic["direct_url"]
                        if pic["type"] == "onshape":
                            output_image_name = output_image_name.with_suffix(".png")
                        else:
                            output_image_name = output_image_name.with_suffix(os.path.splitext(img_src)[1])
                        try:
                            logger.info(f"Fetch: {img_src}")
                            response = requests.get(img_src, timeout=5, headers={
                                "User-Agent": "curl/7.88.1", # pretend to be curl to avoid 429
                                "Accept": "*/*"
                            }, allow_redirects=False)
                            response.raise_for_status()
                        except requests.exceptions.HTTPError as e:
                            logger.info(f"Error downloading image: {e}")
                            continue
                        with open(output_image_name, "wb") as w:
                            for chunk in response.iter_content(chunk_size=8192):
                                w.write(chunk)
                        logger.info(f"Downloaded image {output_image_name} from {img_src}")
                    elif "details" in pic and "base64Image" in pic["details"]:
                        img_src = pic["details"]["base64Image"]
                        img_data = base64.b64decode(img_src)
                        if "PNG" in img_data.decode(errors="replace"):
                            output_image_name = output_image_name.with_suffix(".png")
                        else:
                            output_image_name = output_image_name.with_suffix(".jpeg")
                        with open(output_image_name, "wb") as w:
                            w.write(img_data)
                        logger.info(f"Saved image {output_image_name} from b64 {img_src}")

    class TBAMatchVideoSupplier(datasources.MatchVideoSupplier):
        tba_key: Supplier[str]

        def __init__(self, tba_key: Supplier[str]) -> None:
            super().__init__()
            self.tba_key = tba_key

        def get_match_videos(self, event_key: str) -> dict[str, datasources.MatchVideo]:
            match_videos = {}
            logger.info(f"Fetch: https://thebluealliance.com/api/v3/event/{event_key}/matches")
            response = requests.get(f"https://thebluealliance.com/api/v3/event/{event_key}/matches", headers={
                "X-TBA-Auth-Key": self.tba_key(),
            })
        
            if response.ok and (js := response.json()):
                for match in js:
                    match_videos[match["key"]] = datasources.MatchVideo(
                        [f"https://youtube.com/watch?v={x["key"]}" for x in match["videos"] if x["type"] == "youtube"][0],
                        list(map(lambda x: int(x.removeprefix("frc")), match["alliances"]["red"]["team_keys"] + match["alliances"]["blue"]["team_keys"]))
                    )
            return match_videos

    get_team_data: TBATeamSupplier
    get_schedule: TBAScheduleSupplier
    get_ranks: TBARankSupplier
    get_past_oprs: TbaPastOprSupplier
    get_curr_oprs: TBAEventOprSupplier
    get_coprs: TBACOPRSupplier
    load_robot_images: TBARobotImageLoader
    get_match_vidoes: TBAMatchVideoSupplier

    def get_tba_key(self) -> str:
        return self.tba_key

    def __init__(self, tba_key) -> None:
        self.tba_key = tba_key
        self.get_team_data = self.TBATeamSupplier(self.get_tba_key)
        self.get_schedule = self.TBAScheduleSupplier(self.get_tba_key)
        self.get_ranks = self.TBARankSupplier(self.get_tba_key)
        self.get_past_oprs = self.TbaPastOprSupplier(self.get_tba_key)
        self.get_curr_oprs = self.TBAEventOprSupplier(self.get_tba_key)
        self.get_coprs = self.TBACOPRSupplier(self.get_tba_key)
        self.load_robot_images = self.TBARobotImageLoader(self.get_tba_key)
        self.get_match_vidoes = self.TBAMatchVideoSupplier(self.get_tba_key)