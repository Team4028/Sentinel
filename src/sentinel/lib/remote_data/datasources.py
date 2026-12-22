from __future__ import annotations

from abc import ABC, abstractmethod
from ast import TypeAlias
from dataclasses import dataclass, field
import re

##################
# TEAM INFO
##################

@dataclass
class TeamData:
    Country: str
    State: str
    City: str
    Name: str
    School: str
    RookieYear: str
    PostalCode: str
    Website: str

class TeamDataSupplier(ABC):
    @abstractmethod
    def get_teams_and_team_info(self, event_key: str) -> dict[int, TeamData]:
        pass

##################
# SCHEDULE
##################

@dataclass
class ScheduleMatch:
    k: str
    r: list[int]
    b: list[int]

class EventSchedule:

    matches: list[ScheduleMatch]

    def __init__(self, matches: list[ScheduleMatch] = []) -> None:
        self.matches = matches
        

class ScheduleSupplier(ABC):

    @staticmethod
    @abstractmethod
    def schedule_sorter(match_key: str) -> "sorted.SupportsRichComparison":
        pass

    @abstractmethod
    def get_event_matches(self, event_key: str) -> list[ScheduleMatch]:
        pass

    def get_event_schedule_sorted(self, event_key: str) -> EventSchedule:
        return EventSchedule(sorted(self.get_event_matches(event_key), key=lambda m: self.schedule_sorter(m.k)))

###################################################
# ESTIMATED SCORE (EPA/OPR/ETC.) FROM PAST EVENTS
###################################################

class EstimatedScorePastSupplier(ABC):
    @abstractmethod
    def get_estimated_scores(self, event_key: str, year: int, teams: list[int]) -> dict[int, float]:
        pass

##################
# RANKS
##################

@dataclass
class TeamRank:
    rank: int
    avg_rp: float

class RankSupplier(ABC):

    @abstractmethod
    def get_event_ranks(self, event_key: str, teams: list[int]) -> dict[int, TeamRank]:
        pass

#############################
# ESTIMATED SCORE FROM EVENT
#############################
class CurrentEstimatedScoreSupplier(ABC):
    @abstractmethod
    def get_event_oprs(self, event_key: str) -> dict[int, float]:
        pass

#############################
# COMPONENT OPRS
#############################

type COPRS = dict[str, float] 

class ComponentOPRSupplier(ABC):
    @abstractmethod
    def get_coprs(self, event_key: str, copr_keys) -> dict[int, COPRS]:
        pass

#############################
# ROBOT IMAGES
#############################

class RobotImageLoader(ABC):
    @abstractmethod
    def load_robot_images(self, year: int, team_list: list[int]) -> None:
        pass

#############################
# MATCH VIDEOS
#############################

@dataclass
class MatchVideo:
    link: str
    teams: list[int]

class MatchVideoSupplier(ABC):

    @abstractmethod
    def get_match_videos(self, event_key: str) -> dict[str, MatchVideo]:
        pass

@dataclass
class RemDataStatic:
    teams: list[int] = field(default_factory=list)
    team_info: dict[int, TeamData] = field(default_factory=dict)
    schedule: EventSchedule = field(default_factory=EventSchedule)
    oprs: dict[int, float] = field(default_factory=dict)

@dataclass
class StaticDataSupplier:
    team_loader: TeamDataSupplier
    sched_loader: ScheduleSupplier
    last_opr_loader: EstimatedScorePastSupplier
    robot_image_loader: RobotImageLoader

def load_static_data(loaders: StaticDataSupplier,
                     event_key: str,
                     year: int,
                     last_opr_disabled: bool) -> RemDataStatic:
    team_data = loaders.team_loader.get_teams_and_team_info(event_key)
    teams = list(team_data.keys())
    loaders.robot_image_loader.load_robot_images(year, teams)
    return RemDataStatic(teams, team_data,
                         loaders.sched_loader.get_event_schedule_sorted(event_key),
                         {} if last_opr_disabled else loaders.last_opr_loader.get_estimated_scores(event_key, year, teams))

@dataclass
class RemDataDynamic:
    ranks: dict[int, TeamRank] = field(default_factory=dict)
    oprs: dict[int, float] = field(default_factory=dict)
    coprs: dict[int, COPRS] = field(default_factory=dict)
    videos: dict[str, MatchVideo] = field(default_factory=dict)

@dataclass
class DynamicDataSupplier:
    rank_loader: RankSupplier
    opr_loader: CurrentEstimatedScoreSupplier
    copr_loader: ComponentOPRSupplier
    video_loader: MatchVideoSupplier

def load_dyn_data(loaders: DynamicDataSupplier,
                  event_key: str,
                  copr_keys: str,
                  team_list: list[int]):
    return RemDataDynamic(
        loaders.rank_loader.get_event_ranks(event_key, team_list),
        loaders.opr_loader.get_event_oprs(event_key),
        loaders.copr_loader.get_coprs(event_key, copr_keys),
        loaders.video_loader.get_match_videos(event_key)
    )

########################
#      PREDICTIONS
########################
@dataclass
class MatchPrediction:
    winner: str
    win_prob_red: float
    score_red: float
    score_blue: float
    est_rps_red: float
    est_rps_blue: float

    def to_dict(self):
        return {
            "winner": self.winner,
            "red_win_prob": self.win_prob_red,
            "red_Score": self.score_red,
            "blue_Score": self.score_blue,
            "est_rps_red": self.est_rps_red,
            "est_rps_blue": self.est_rps_blue,
        }


class MatchPredictionSupplier(ABC):
    @abstractmethod
    def get_match_preds(self, event_key: str) -> dict[str, MatchPrediction]:
        pass

@dataclass
class RemDataPredict:
    points_added: dict[int, float] = field(default_factory=dict)
    match_preds: dict[str, MatchPrediction] = field(default_factory=dict)


@dataclass
class RemDataPredictSupplier:
    points_added_loader: CurrentEstimatedScoreSupplier
    match_preds_loader: MatchPredictionSupplier

def load_pred_data(loaders: RemDataPredictSupplier, event_key: str):
    return RemDataPredict(
        loaders.points_added_loader.get_event_oprs(event_key),
        loaders.match_preds_loader.get_match_preds(event_key)
    )