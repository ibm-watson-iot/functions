# *****************************************************************************
# © Copyright IBM Corp. 2018, 2026  All Rights Reserved.
#
# This program and the accompanying materials
# are made available under the terms of the Apache V2.0 license
# which accompanies this distribution, and is available at
# http://www.apache.org/licenses/LICENSE-2.0
#
# *****************************************************************************

"""
The Built In Functions module contains preinstalled functions
"""

import bisect
import datetime as dt
import logging
import re
import time
import warnings
import ast 
from collections import OrderedDict
from decimal import Decimal

import numpy as np
import scipy as sp
import pandas as pd
from sqlalchemy import String

from .base import (BaseTransformer, BaseEvent, BaseSCDLookup, BaseSCDLookupWithDefault, BaseMetadataProvider,
                   BasePreload, BaseDatabaseLookup, BaseDataSource, BaseDBActivityMerge, BaseSimpleAggregator,
                   DataExpanderTransformer, BaseFunction)
from .loader import _generate_metadata
from .ui import (UISingle, UIMultiItem, UIFunctionOutSingle, UISingleItem, UIFunctionOutMulti, UIMulti, UIExpression,
                 UIText, UIParameters)
from .util import adjust_probabilities, reset_df_index, asList, UNIQUE_EXTENSION_LABEL, \
    rollback_to_interval_boundary, find_frequency_from_data_item, get_calc_metric_data
#from ibm_watson_machine_learning import APIClient
from ibm_watsonx_ai import APIClient, Credentials
#from ibm_watson_studio_lib import access_project_or_space
from sqlalchemy import func
from iotfunctions import  dbtables


logger = logging.getLogger(__name__)
PACKAGE_URL = 'git+https://github.com/ibm-watson-iot/functions.git@'
_IS_PREINSTALLED = True


class ActivityDuration(BaseDBActivityMerge):
    """
    Merge data from multiple tables containing activities. An activity table
    must have a deviceid, activity_code, start_date and end_date. The
    function returns an activity duration for each selected activity code.
    """

    _is_instance_level_logged = False

    def __init__(self, table_name, activity_codes, activity_duration=None, additional_items=None,
                 additional_output_names=None):
        super().__init__(input_activities=activity_codes, activity_duration=activity_duration,
                         additional_items=additional_items, additional_output_names=additional_output_names)

        self.table_name = table_name
        self.activity_codes = activity_codes
        self.activities_metadata[table_name] = activity_codes
        self.activities_custom_query_metadata = {}

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingle(name='table_name', datatype=str, description='Source table name', ))
        inputs.append(UIMulti(name='activity_codes', datatype=str, description='Comma separated list of activity codes',
                              output_item='activity_duration', is_output_datatype_derived=False, output_datatype=float))
        inputs.append(UIMulti(name='additional_items', datatype=str, required=False,
                              description='Comma separated list of additional column names to retrieve',
                              output_item='additional_output_names', is_output_datatype_derived=True,
                              output_datatype=None))
        outputs = []

        return (inputs, outputs)


class AggregateWithExpression(BaseSimpleAggregator):
    """
    Create aggregation using expression. The calculation is evaluated for
    each data_item selected. The data item will be made available as a
    Pandas Series. Refer to the Pandas series using the local variable named
    "x". The expression must return a scalar value.

    Example:

    x.max() - x.min()

    """
    def __init__(self, source=None, expression=None, name=None):
        super().__init__()
        logger.info('AggregateWithExpression _init')

        self.source = source
        self.expression = expression
        self.name = name

    @classmethod
    def build_ui(cls):
        inputs = []
        inputs.append(UIMultiItem(name='source', datatype=None,
                                  description=('Choose the data items that you would like to aggregate'),
                                  output_item='name', is_output_datatype_derived=True))
        inputs.append(UIExpression(name='expression', description='Paste in or type an AS expression'))
        return (inputs, [])

    def execute(self, x):
        logger.info('Execute AggregateWithExpression')
        logger.debug('Source=' + str(self.source) +  ', Expression=' +  str(self.expression) + ', Name=' + str(self.name))
        y = eval(self.expression)

        self.log_df_info(y, 'AggregateWithExpression evaluation')
        return y

class AggregateTimeInState(BaseSimpleAggregator):
    """
    Creates aggregation from the output of StateTimePreparation, a string
    encoded triple of a state change variable (-1 for leaving the state,
    0 for no change, 1 for entering the state) together with the current state
    and a unix epoch timestamp.
    It computes the overall number of seconds spent in a particular state.
    """

    def __init__(self, source=None, name=None):
        super().__init__()
        logger.info('AggregateTimeInState _init')

        self.source = source
        self.name = name
        print(dir(self))

    @classmethod
    def build_ui(cls):
        inputs = []
        inputs.append(UISingleItem(name='source', datatype=None,
                                  description='Output of StateTimePreparation to aggregate over'))

        outputs = []
        outputs.append(
            UIFunctionOutSingle(name='name', datatype=float,
                                description='Overall amount of seconds spent in a particular state'))

        return (inputs, outputs)

    def execute(self, group):
        logger.info('Execute AggregateTimeInState')

        lg = group.size
        if lg < 2:
            # We need at least two data points for function sp.interpolate.interp1d()
            logger.info(f'AggregateTimeInState no elements - returns 0 seconds, from {lg}')
            return 0.0

        # debug stuff
        #pd.set_option("display.max_rows", 50)
        #logger.info(str(group))

        df_group_exp = group.str.split(pat=',', n=3, expand=True)
        #logger.info(str(df_group_exp))

        gchange = None
        gstate = None
        gtime = None
        try:
            gchange = np.append(df_group_exp[0].values.astype(int), 0)
            gstate = np.append(df_group_exp[1].values.astype(int), 0)
            gtime = df_group_exp[2].values.astype(int)
        except Exception as esplit:
            logger.info('AggregateTimeInState elements with NaN- returns 0 seconds, from ' + str(gchange.size))
            return 0.0

        linear_interpolate = sp.interpolate.interp1d(np.arange(0, len(gtime)), gtime,
                                     kind='linear', fill_value='extrapolate')
        gtime = np.append(gtime, linear_interpolate(len(gtime)))


        # no statechange at all
        if not np.any(gchange):
            logger.debug('AggregateTimeInState: no state change at all in this aggregation, inject it')
            gchange[0] = gstate[0]
            gchange[-1] = -gstate[0]


        # look for state change 2 - start interval for StateTimePrep
        #
        # |  previous run  -1 ...  |2 ..  1 next run    |

        flag = 0
        index = 0
        with np.nditer(gchange, op_flags=['readwrite']) as it:
            for x in it:
                # apparently a StateTimePrep interval start, adjust
                if x == 2:
                    # we haven't seen a statechange yet, so state == statechange
                    if flag == 0:
                        x[...] = gstate[index]
                        x = gstate[index]
                    # we have seen a statechange before, check whether our state is different
                    elif gstate[index] != flag:
                        x[...] = -flag
                        x = -flag
                    # same state as before, just set to zero
                    else:
                        x[...] = 0
                        x = 0
                # no interval start but state change, so change the flag accordingly
                #   if x had been 2 before it is now corrected
                if x != 0:
                    flag = x
                index += 1

        # now reduce false statechange sequences like -1, 0, 0, -1, 0, 1
        #logger.info('HERE1: ' + str(gchange[0:400]))
        flag = 0
        with np.nditer(gchange, op_flags=['readwrite']) as it:
            for x in it:
                if flag == 0 and x != 0:
                    flag = x
                elif flag == x:
                    x[...] = 0
                elif flag == -x:
                    flag = x

        # adjust for intervals cut in half by aggregation
        '''
        +---------------------------- Interval ------------------------+
        0            1           -1           1           -1           0
          negative     positive     negative     positive     negative
          (ignore)       ADD        (ignore)      ADD         (ignore)

        0            1           -1           1                        0
          (ignore)       ADD        (ignore)      ADD


        0           -1            1          -1            1           0
           ADD         ignore         ADD        ignore       ADD

        0           -1            1          -1                        0
           ADD         ignore         ADD        (ignore)
        '''

        # first non zero index
        nonzeroMin = 0
        nonzeroMax = 0
        try:
            nonzeroMin = np.min(np.nonzero(gchange))
            nonzeroMax = np.max(np.nonzero(gchange))
        except Exception:
            logger.info('AggregateTimeInState all elements zero - returns 0 seconds, from ' + str(gchange.size))
            return 0.0
            pass

        if nonzeroMin > 0:
            #logger.info('YES1 ' + str(nonzeroMin) + ' ' + str(gchange[nonzeroMin]))
            if gchange[nonzeroMin] < 0:
                gchange[0] = 1
        else:
            #logger.info('NO 1 ' + str(nonzeroMin) + ' ' + str(gchange[nonzeroMin]))
            if gchange[0] < 0:
                gchange[0] = 0

        if nonzeroMax > 0:
            #logger.info('YES2 ' + str(nonzeroMax) + ' ' + str(gchange[nonzeroMax]))
            if gchange[nonzeroMax] > 0:
                gchange[-1] = -1
                # if nonzeroMax is last, ignore
                if gchange[nonzeroMax] < 0:
                    gchange[-1] = 0

        # we have odd
        #   -1     1    -1      -> gchange[0] = 0
        #    1    -1     1      -> gchange[-1] = 0
        #         even
        #   -1     1    -1     1   -> gchange[0] = 0 & gchange[-1] = 0
        #    1    -1     1    -1
        # small
        #   -1     1
        #    1    -1
        # smallest
        #   -1           -> gchange[0] = 0
        #    1           -> gchange[0] = 0

        siz = 0
        try:
            siz = np.count_nonzero(gchange)
            if siz == 1:
                gchange[0] = 0
            elif siz == 2 or siz == 0:
                print(2)
            elif siz % 2 != 0:
                # odd
                if gchange[0] == -1: gchange[0] = 0
                else: gchange[-1] = 0
            else:
                # even
                if gchange[0] == -1:
                    gchange[0] = 0
                    gchange[-1] = 0
        except Exception:
            logger.debug('AggregateTimeInState: no state change')
            pass

        #logger.debug('HERE2: ' + str(gchange[0:400]))
        logger.debug('AggregateTimeInState:  state changes ' + str(np.count_nonzero(gchange == 1)) +\
                     ' ' + str(np.count_nonzero(gchange == -1)))

        y = -(gchange * gtime).sum()
        #y = gtime.sum()
        logger.info(str(y))
        if y < 0:
            y = 0.0
        logger.info('AggregateTimeInState returns ' + str(y) + ' seconds, computed from ' + str(gchange.size))
        return y

class StateTimePreparation(BaseTransformer):
    '''
    Together with AggregateTimeInState StateTimePreparation
    calculates the amount of time a selected metric has been in a
    particular state.
    StateTimePreparation outputs an encoded triple of a state variable,
    a state change variable (-1 for leaving the state, 0 for no change,
     1 for entering the state) together with a unix epoch
    timestamp.
    The condition for the state change is given as binary operator
    together with the second argument, for example
    ">= 37"  ( for fever) or "=='running'" (for process states)
    '''
    def __init__(self, source=None, state_name=None, name=None):
        super().__init__()
        logger.info('StateTimePrep _init')

        self.source = source
        self.state_name = state_name
        self.name = name
        print(dir(self))

    @classmethod
    def build_ui(cls):
        inputs = []
        inputs.append(UISingleItem(name='source', datatype=float,
                                  description='Data item to compute the state change array from'))
        inputs.append(UISingle(name='state_name', datatype=str,
                               description='Condition for the state change array computation'))
        outputs = []
        outputs.append(
            UIFunctionOutSingle(name='name', datatype=str, description='State change array output'))

        return (inputs, outputs)

    def execute(self, df):

        logger.debug('Execute StateTimePrep')
        df_copy = df # no copy

        # set output columns to zero
        df_copy[self.state_name] = 0

        # group over entities
        group_base = [pd.Grouper(axis=0, level=0)]

        if not df_copy.empty:
            df_copy = df_copy.groupby(group_base, group_keys=False).apply(self._calc)
        else:
            # Add output column to prevent subsequent KPI functions from failing because of missing columns in
            # internal data frame
            df_copy[self.name] = None

        logger.debug('StateTimePrep done')
        return df_copy

    def _calc(self, df):
        logger.info('Execute StateTimePrep per entity')

        index_names = df.index.names
        ts_name = df.index.names[1]  # TODO: deal with non-standard dataframes (no timestamp)

        logger.info('Source: ' + self.source +  ', ts_name ' + ts_name + ', state_name ' +  self.state_name +  ', Name: ' + self.name +
                    ', Entity: ' + df.index[0][0])

        df_copy = df.reset_index()

        # pair of +- seconds and regular timestamp
        vstate = eval("df_copy[self.source] " + self.state_name).astype(int).values.astype(int)
        #vchange = eval("df_copy[self.source] " + self.state_name).astype(int).diff().values.astype(int)
        vchange = np.diff(vstate, prepend=2)

        logger.info("vstate: " + str(vstate))
        logger.info("vchange: " + str(vchange))

        #v1 = np.roll(v1_, -1)  # push the first element, NaN, to the end
        # v1[-1] = 0

        # first value is a NaN, replace it with special value for Aggregator
        vchange[0] = 2

        logger.info(df_copy[ts_name].astype(int));

        #logger.debug('HERE: ' + str(v1[0:600]))

        df_copy['__intermediate1__'] = vchange
        df_copy['__intermediate2__'] = vstate
        df_copy['__intermediate3__'] = (df_copy[ts_name].astype(int)// 1000000000)

        df_copy[self.name] = df_copy['__intermediate1__'].map(str) + ',' +\
                             df_copy['__intermediate2__'].map(str) + ',' +\
                             df_copy['__intermediate3__'].map(str) + ',' + df.index[0][0]

        df_copy.drop(columns=['__intermediate1__','__intermediate2__','__intermediate3__'], inplace=True)


        return df_copy.set_index(index_names)


class AlertExpression(BaseEvent):
    """
    Create alerts that are triggered when data values the expression is True
    """

    def __init__(self, expression, alert_name, **kwargs):
        self.expression = expression
        self.alert_name = alert_name
        super().__init__()

    def _calc(self, df):
        """
        unused
        """
        return df

    def execute(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        df = df.copy()
        if '${' in self.expression:
            expr = re.sub(r"\$\{(\w+)\}", r"df['\1']", self.expression)
            msg = 'Expression converted to %s. ' % expr
        else:
            expr = self.expression
            msg = 'Expression (%s). ' % expr
        self.trace_append(msg)
        df[self.alert_name] = np.where(eval(expr), True, None)
        return df

    def get_input_items(self):
        items = self.get_expression_items(self.expression)
        return items

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIExpression(name='expression',
                                   description="Define alert expression using pandas systax. Example: df['inlet_temperature']>50"))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='alert_name', datatype=bool, description='Output of alert function'))
        return (inputs, outputs)

class AlertByOccurrencesCount(BaseEvent):

    def _create_timedelta(self, value, unit_str):
        """Create timedelta from value and unit string."""
        unit = unit_str.lower() if unit_str else 'minutes'
        return dt.timedelta(**{unit: value})

    def __init__(self, expression, min_occurrences, time_window, window_type, window_time_unit, occurrence_mode, alert_name,cooldown=0, cooldown_time_unit=None, **kwargs):
        self.expression = expression
        self.min_occurrences = min_occurrences
        self.time_window = time_window
        self.window_type = window_type
        self.window_time_unit = window_time_unit
        self.cooldown = cooldown
        self.cooldown_time_unit = cooldown_time_unit
        self.occurrence_mode = occurrence_mode
        if self.window_type == '':
            self.window_type = 'Sliding'
        if self.occurrence_mode == '':
            self.occurrence_mode = 'RISING EDGE'
        self.T = self._create_timedelta(self.time_window, self.window_time_unit)
        self.cool_down_period = self._create_timedelta(self.cooldown, self.cooldown_time_unit)
        self.alert_name = alert_name
        self.cache = None
        super().__init__()

    def execute(self, df):
        self.cache = dbtables.DBDataCache(self.dms.tenant_id, self.dms.entity_type_id, self.dms.schema, self.dms.db_connection,
                                                                            self.dms.db_type)
        df = df.copy()
        df[self.alert_name] = None
        cond = eval(self.expression)
        logger.debug(f'Condition found: {cond}')
        kpi_function_id = self.dms.data_items.get(self.alert_name).get('kpiFunctionDto').get(
                'kpiFunctionId')
        if not kpi_function_id:
            raise ValueError(f'No KPI_FUNCTION_ID found for alert {self.alert_name}. Cannot persist alert state.')
        if not self.dms.running_with_backtrack:
            self.cache.delete_backtrack_cache(kpi_function_id)
        cache_data = self.cache.retrieve_alert_cache(kpi_function_id, self.dms.running_with_backtrack)
        cache_df = cache_data.copy() if cache_data is not None else pd.DataFrame(
                columns=pd.Index(['last_condition_state', 'breach_timestamps', 'cooldown_until', 'first_alert_time', 'last_ts_had_alert']))
        # Normalize breach_timestamps to lists to avoid mixed ndarray/list types in PyArrow
        if cache_data is not None and 'breach_timestamps' in cache_df.columns:
            cache_df['breach_timestamps'] = cache_df['breach_timestamps'].apply(
                lambda x: x.tolist() if isinstance(x, np.ndarray) else (list(x) if x is not None else [])
            )
            # Detect if this is the first cycle of a backtrack run
        is_first_cycle = False
        if hasattr(self.dms, 'cycle_id') and self.dms.cycle_id is not None and self.dms.running_with_backtrack:
            is_first_cycle = (self.dms.cycle_id == 1)
            logger.debug(f'Current cycle: {self.dms.cycle_id}, is_first_cycle: {is_first_cycle}')
        for entity_id in df.index.get_level_values('id').unique():
            logger.debug(f'Processing device {entity_id}')
            entity_cond = cond.loc[entity_id]
            if len(entity_cond) == 0:
                continue
            breach_timestamps = []
            last_condition_state = None
            cooldown_until = None
            first_alert_from_previous_run = None
            last_ts_had_alert_in_previous_run = False
            
            # load all cache data
            if cache_data is not None and entity_id in cache_data.index:
                if is_first_cycle:
                    first_alert_from_previous_run = cache_data.loc[entity_id, 'first_alert_time']
                else:
                    breach_timestamps = cache_data.loc[entity_id, 'breach_timestamps']
                    if isinstance(breach_timestamps, np.ndarray):
                        breach_timestamps = cache_data.loc[entity_id, 'breach_timestamps'].tolist()
                    cooldown_until = cache_data.loc[entity_id, 'cooldown_until']
                    last_condition_state = cache_data.loc[entity_id, 'last_condition_state']
                    # Load the boolean flag for normal mode
                    if not self.dms.running_with_backtrack and 'last_ts_had_alert' in cache_data.columns:
                        last_ts_had_alert_in_previous_run = cache_data.loc[entity_id, 'last_ts_had_alert']
                        if pd.isna(last_ts_had_alert_in_previous_run):
                            last_ts_had_alert_in_previous_run = False
            new_occurrences = []
            if self.occurrence_mode == 'RISING EDGE':
                if len(entity_cond) > 0:
                    prev_state = last_condition_state if last_condition_state is not None else False
                    shifted_cond = entity_cond.shift(1, fill_value=prev_state)
                    rising_edges = entity_cond & ~shifted_cond
                    new_occurrences.extend(rising_edges[rising_edges].index.tolist())
            elif self.occurrence_mode == 'EVERY TYPE EVALUATION':
                new_occurrences.extend(entity_cond[entity_cond].index.tolist())
            logger.debug(f'New occurrences: {new_occurrences}')
            all_occurrences = breach_timestamps + new_occurrences
            all_occurrences.sort()  # Ensure we process time chronologically

            active_occurrences = []
            first_alert_in_this_run = None  # Track first alert in current run

            # In normal mode, if last timestamp of previous run had alert, setting first timestamp to alert
            if not self.dms.running_with_backtrack and last_ts_had_alert_in_previous_run and len(entity_cond) > 0:
                first_ts = entity_cond.index[0]
                df.loc[(entity_id, first_ts), self.alert_name] = True
                logger.info(f'Set first timestamp {first_ts} to alert=True for entity {entity_id} (previous run last timestamp had alert)')

            # During backtrack first cycle with previous alert, apply cooldown
            if self.dms.running_with_backtrack and is_first_cycle and pd.notna(first_alert_from_previous_run) and self.cooldown:
                if self.window_type == 'Tumbling':
                    freq_map = {'Minutes': 'min', '': 'min', 'Hours': 'h', 'Days': 'D'}
                    freq = f'{int(self.time_window)}{freq_map.get(self.window_time_unit, "min")}'
                    window_start = pd.Timestamp(first_alert_from_previous_run).floor(freq)
                    window_end = window_start + self.T
                    cooldown_until = window_end + self.cool_down_period
                else:
                    cooldown_until = pd.Timestamp(first_alert_from_previous_run) + self.cool_down_period
                logger.info(f'Backtrack: Applying cooldown from previous run first alert {first_alert_from_previous_run} until {cooldown_until}')
                active_occurrences.clear()
            
            for ts in all_occurrences:

                active_occurrences.append(ts)

                if self.window_type == 'Sliding':
                    cutoff = ts - self.T
                    active_occurrences = [t for t in active_occurrences if t > cutoff]
                else:
                    # Tumbling window: [start, end) - inclusive start, exclusive end
                    freq_map = {'Minutes': 'min', '': 'min', 'Hours': 'h', 'Days': 'D'}
                    freq = f'{int(self.time_window)}{freq_map.get(self.window_time_unit, "min")}'
                    window_start = pd.Timestamp(ts).floor(freq)
                    window_end = window_start + self.T
                    active_occurrences = [t for t in active_occurrences
                         if window_start <= t < window_end]
                if ts == first_alert_from_previous_run:
                    logger.debug(f'BREACH FOUND for alert {self.alert_name} at {ts} from previous run in backtrack')
                    df.loc[(entity_id, ts), self.alert_name] = True
                    if is_first_cycle and first_alert_in_this_run is None:
                        first_alert_in_this_run = ts
                    active_occurrences.clear()
                elif len(active_occurrences) >= self.min_occurrences and (cooldown_until is None or ts > cooldown_until):
                    logger.debug(f'BREACH FOUND for alert {self.alert_name} at {ts}')
                    df.loc[(entity_id, ts), self.alert_name] = True

                    # Track first alert in this run
                    if is_first_cycle and first_alert_in_this_run is None:
                        first_alert_in_this_run = ts
                        logger.info(f'First alert in this run detected at {ts}')


                    # For tumbling windows, set cooldown to prevent multiple alerts in same window
                    if self.window_type == 'Tumbling':
                        # Calculate end of current tumbling window
                        freq_map = {'Minutes': 'min', '': 'min', 'Hours': 'h', 'Days': 'D'}
                        freq = f'{int(self.time_window)}{freq_map.get(self.window_time_unit, "min")}'
                        window_start = pd.Timestamp(ts).floor(freq)
                        window_end = window_start + self.T
                        
                        # If user specified cooldown, add it to window end
                        # Otherwise, cooldown is just until window end
                        if self.cooldown:
                            cooldown_until = window_end + self.cool_down_period
                            logger.debug(f'Tumbling window: Setting cooldown until window end + cooldown at {cooldown_until}')
                        else:
                            cooldown_until = window_end
                            logger.debug(f'Tumbling window: Setting cooldown until end of window at {cooldown_until}')
                    elif self.cooldown:
                        # For sliding windows, use user-specified cooldown from alert timestamp
                        cooldown_until = ts + self.cool_down_period

                    active_occurrences.clear()
            # Check if the LAST timestamp in the current cycle has an alert
            last_ts_had_alert = False
            if len(entity_cond) > 0:
                last_ts_in_cycle = entity_cond.index[-1]
                try:
                    last_status = df.loc[(entity_id, last_ts_in_cycle), self.alert_name]
                    last_status = last_status.iloc[-1] if isinstance(last_status, pd.Series) else last_status
                    last_ts_had_alert = bool(last_status) if not pd.isna(last_status) else False
                except KeyError:
                    last_ts_had_alert = False

            if is_first_cycle:
                # If this run generated a new alert, use it.
                # Otherwise, carry forward the previous cycle's alert.
                if pd.notna(first_alert_in_this_run):
                    first_alert_in_this_run = first_alert_in_this_run
                else:
                    first_alert_in_this_run = first_alert_from_previous_run
            
            cache_df.loc[entity_id] = {
                'last_condition_state': entity_cond.iloc[-1] if len(entity_cond) > 0 else None,
                'breach_timestamps': active_occurrences,  # Only save what's left in the current window
                'cooldown_until': cooldown_until,
                'first_alert_time': first_alert_in_this_run if is_first_cycle else (cache_df.loc[entity_id, 'first_alert_time'] if entity_id in cache_df.index else None),
                'last_ts_had_alert': last_ts_had_alert if not self.dms.running_with_backtrack else False,
            }
        self.cache.store_alert_cache(kpi_function_id, cache_df, self.dms.running_with_backtrack)
        return df

    def get_input_items(self):
        items = self.get_expression_items(self.expression)
        return items

    @classmethod
    def build_ui(cls):
        inputs = [
            UIExpression(name='expression',
                         description='Condition expression (e.g., df["temp_c"] > 80)'),
            UISingle(name='min_occurrences', datatype=int,
                     description='Minimum number of occurrences'),
            UISingle(
                name='occurrence_mode',
                datatype=str,
                description='RISING_EDGE - Count only on false → true transitions, '
                            'EVERY_TYPE_EVALUATION  - counts every evaluation tick where condition is true',
                values=['RISING EDGE', 'EVERY TYPE EVALUATION']
            ),
            UISingle(name='time_window', datatype=float,
                     description='Time window'),
            UISingle(
                name='window_time_unit',
                datatype=str,
                description='Select the time unit for the window duration, default is minutes',
                values=['Minutes', 'Hours', 'Days']
            ),
            UISingle(
                name='window_type',
                datatype=str,
                description='Window type: sliding or tumbling',
                values=['Sliding', 'Tumbling'],
            ),
            UISingle(name='cooldown', datatype=int, required=False,
                     description='Minimum time between consecutive alert firings'),
            UISingle(
                name='cooldown_time_unit',
                datatype=str,
                description='Select the time unit for the cooldown duration, default is minutes',
                values=['Minutes', 'Hours', 'Days'],
                required=False
            ),        
        ]
        outputs = [
            UIFunctionOutSingle(name='alert_name', datatype=bool,
                                description='Alert output')
        ]
        return (inputs, outputs)

class AlertExpressionWithFilter(BaseEvent):
    """
    Create alerts that are triggered when data values the expression is True
    """

    def __init__(self, expression, dimension_name, dimension_value, alert_name, **kwargs):
        self.dimension_name = dimension_name
        self.dimension_value = dimension_value
        self.expression = expression
        self.pulse_trigger = False
        self.alert_name = alert_name
        self.alert_end = None
        logger.info(
            'AlertExpressionWithFilter  dim: ' + str(dimension_name) + '  exp: ' + str(expression) + '  alert: ' + str(
                alert_name))
        super().__init__()

    # evaluate alerts by entity
    def _calc(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        df = df.copy()
        logger.info('AlertExpressionWithFilter  exp: ' + self.expression + '  input: ' + str(df.columns))

        expr = self.expression

        if '${' in expr:
            expr = re.sub(r"\$\{(\w+)\}", r"df['\1']", expr)
            msg = 'Expression converted to %s. ' % expr
        else:
            msg = 'Expression (%s). ' % expr

        self.trace_append(msg)

        expr = str(expr)
        logger.info('AlertExpressionWithFilter  - after regexp: ' + expr)

        try:
            evl = eval(expr)
            n1 = np.where(evl, 1, 0)
            if self.dimension_name is None or self.dimension_value is None or len(self.dimension_name) == 0 or len(
                    self.dimension_value) == 0:
                n2 = n1
                np_res = n1
            else:
                n2 = np.where(df[self.dimension_name] == self.dimension_value, 1, 0)
                np_res = np.multiply(n1, n2)

            # get time index
            ts_ind = df.index.get_level_values(self._entity_type._timestamp)

            if self.pulse_trigger:
                # walk through all subsequences starting with the longest
                # and replace all True with True, False, False, ...
                for i in range(np_res.size, 2, -1):
                    for j in range(0, i - 1):
                        if np.all(np_res[j:i]):
                            np_res[j + 1:i] = np.zeros(i - j - 1, dtype=int)
                            np_res[j] = i - j  # keep track of sequence length

                if self.alert_end is not None:
                    alert_end = np.zeros(np_res.size)
                    for i in range(np_res.size):
                        if np_res[i] > 0:
                            alert_end[i] = ts_ind[i]

            else:
                if self.alert_end is not None:
                    df[self.alert_end] = df.index[0]

            logger.info('AlertExpressionWithFilter  shapes ' + str(n1.shape) + ' ' + str(n2.shape) + ' ' + str(
                np_res.shape) + '  results\n - ' + str(n1) + '\n - ' + str(n2) + '\n - ' + str(np_res))
            df[self.alert_name] = np_res

        except Exception as e:
            logger.info('AlertExpressionWithFilter  eval for ' + expr + ' failed with ' + str(e))
            df[self.alert_name] = None
            pass

        return df

    def execute(self, df):
        """
        unused
        """
        return super().execute(df)

    def get_input_items(self):
        items = set(self.dimension_name)
        items = items | self.get_expression_items(self.expression)
        return items

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingleItem(name='dimension_name', datatype=str))
        inputs.append(UISingle(name='dimension_value', datatype=str, description='Dimension Filter Value'))
        inputs.append(UIExpression(name='expression', description="Define alert expression using pandas systax. \
                                                Example: df['inlet_temperature']>50. ${pressure} will be substituted \
                                                with df['pressure'] before evaluation, ${} with df[<dimension_name>]"))

        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='alert_name', datatype=bool, description='Output of alert function'))
        return (inputs, outputs)


def _create_timedelta(value, unit_str):
    """Create timedelta from value and unit string."""
    unit = unit_str.lower() if unit_str else 'minutes'
    return dt.timedelta(**{unit: value})


class AlertByAtMostCount(BaseEvent):
    """
    Fire an alert when the condition has been true at most max_occurrences times within the time window.
    Supports sliding and tumbling windows, plus an optional cooldown between consecutive alerts.
    """

    def __init__(self, expression, max_occurrences, time_window, window_type, window_time_unit, alert_name,cooldown=0, cooldown_time_unit=None, **kwargs):
        self.expression = expression
        self.max_occurrences = max_occurrences
        self.time_window = time_window
        self.window_type = window_type
        self.window_time_unit = window_time_unit
        self.cooldown = cooldown
        self.cooldown_time_unit = cooldown_time_unit
        if self.window_type == '':
            self.window_type = 'Sliding'
        self.T = _create_timedelta(self.time_window, self.window_time_unit)
        self.cool_down_period = _create_timedelta(self.cooldown, self.cooldown_time_unit)
        self.alert_name = alert_name
        self.cache = None
        super().__init__()

    def execute(self, df):
        """
        Evaluate every row and fire an alert where the count of true-condition
        rows within the COMPLETED window is <= max_occurrences (at-most semantics).

        A window is only evaluated once it is complete (mature):

        Sliding window:
          Only fire at ts if ts >= first_data_ts + T.  At that point the window
          (ts-T, ts] is full — at least T worth of data preceded it.
          Firing on a partial window is incorrect: with max_occ=3 and 5 breaches
          arriving in the first 5 min, the alert must NOT fire at t=0 just because
          only 1 row is in the window at that moment.

        Tumbling window:
          Only fire once the window closes, i.e. at the first row that belongs to
          the NEXT tumbling window (ts >= prev_window_end).  The count of the
          just-closed window is evaluated and alert fires if count <= max_occurrences.

        breach_timestamps in the cache carries over the true-condition timestamps
        from the previous cycle that still fall inside the window.
        """
        self.cache = dbtables.DBDataCache(self.dms.tenant_id, self.dms.entity_type_id, self.dms.schema,
                                          self.dms.db_connection,
                                          self.dms.db_type)
        df = df.copy()
        df[self.alert_name] = None
        cond = eval(self.expression)
        logger.debug(f'Condition found: {cond}')
        kpi_function_id = self.dms.data_items.get(self.alert_name).get('kpiFunctionDto').get(
            'kpiFunctionId')
        if not kpi_function_id:
            raise ValueError(f'No KPI_FUNCTION_ID found for alert {self.alert_name}. Cannot persist alert state.')
        if not self.dms.running_with_backtrack:
            self.cache.delete_backtrack_cache(kpi_function_id)
        cache_data = self.cache.retrieve_alert_cache(kpi_function_id, self.dms.running_with_backtrack)
        cache_df = cache_data.copy() if cache_data is not None else pd.DataFrame(
            columns=pd.Index(['last_condition_state', 'breach_timestamps', 'cooldown_until', 'first_alert_time',
                              'last_ts_had_alert', 'prev_window_end', 'earliest_data_ts']))
        # Normalize breach_timestamps to lists to avoid mixed ndarray/list types in PyArrow
        if cache_data is not None and 'breach_timestamps' in cache_df.columns:
            cache_df['breach_timestamps'] = cache_df['breach_timestamps'].apply(
                lambda x: x.tolist() if isinstance(x, np.ndarray) else (list(x) if x is not None else [])
            )
        # Detect if this is the first cycle of a backtrack run
        is_first_cycle = False
        if hasattr(self.dms, 'cycle_id') and self.dms.cycle_id is not None and self.dms.running_with_backtrack:
            is_first_cycle = (self.dms.cycle_id == 1)
            logger.debug(f'Current cycle: {self.dms.cycle_id}, is_first_cycle: {is_first_cycle}')

        freq_map = {'Minutes': 'min', '': 'min', 'Hours': 'h', 'Days': 'D'}

        for entity_id in df.index.get_level_values('id').unique():
            logger.debug(f'Processing device {entity_id}')
            entity_cond = cond.loc[entity_id]
            if len(entity_cond) == 0:
                continue

            # Timestamps from the current cycle where the condition is True
            new_true_ts = entity_cond[entity_cond].index.tolist()

            # State loaded from cache
            cached_true_ts = []      # true-condition timestamps from previous cycles still in range
            cooldown_until = None
            first_alert_from_previous_run = None
            last_ts_had_alert_in_previous_run = False
            cached_prev_window_end = None   # tumbling: last window boundary from previous cycle
            cached_earliest_data_ts = None  # sliding: earliest ts seen across all cycles

            if cache_data is not None and entity_id in cache_data.index:
                if is_first_cycle:
                    first_alert_from_previous_run = cache_data.loc[entity_id, 'first_alert_time']
                else:
                    raw = cache_data.loc[entity_id, 'breach_timestamps']
                    cached_true_ts = raw.tolist() if isinstance(raw, np.ndarray) else (list(raw) if raw is not None else [])
                    cooldown_until = cache_data.loc[entity_id, 'cooldown_until']
                    if not self.dms.running_with_backtrack and 'last_ts_had_alert' in cache_data.columns:
                        last_ts_had_alert_in_previous_run = cache_data.loc[entity_id, 'last_ts_had_alert']
                        if pd.isna(last_ts_had_alert_in_previous_run):
                            last_ts_had_alert_in_previous_run = False
                    if self.window_type == 'Tumbling' and 'prev_window_end' in cache_data.columns:
                        pwe = cache_data.loc[entity_id, 'prev_window_end']
                        cached_prev_window_end = None if pd.isna(pwe) else pwe
                    if 'earliest_data_ts' in cache_data.columns:
                        edt = cache_data.loc[entity_id, 'earliest_data_ts']
                        cached_earliest_data_ts = None if pd.isna(edt) else edt

            # All true-condition timestamps (cached + this cycle), sorted
            all_true_ts = sorted(set(cached_true_ts + new_true_ts))

            # In normal mode, carry forward alert from last timestamp of previous run
            if not self.dms.running_with_backtrack and last_ts_had_alert_in_previous_run and len(entity_cond) > 0:
                first_ts = entity_cond.index[0]
                df.loc[(entity_id, first_ts), self.alert_name] = True
                logger.info(
                    f'Set first timestamp {first_ts} to alert=True for entity {entity_id} (previous run last ts had alert)')

            # Backtrack first-cycle cooldown from the previous run's first alert
            if self.dms.running_with_backtrack and is_first_cycle and pd.notna(
                    first_alert_from_previous_run) and self.cooldown:
                if self.window_type == 'Tumbling':
                    freq = f'{int(self.time_window)}{freq_map.get(self.window_time_unit, "min")}'
                    window_start = pd.Timestamp(first_alert_from_previous_run).floor(freq)
                    window_end = window_start + self.T
                    cooldown_until = window_end + self.cool_down_period
                else:
                    cooldown_until = pd.Timestamp(first_alert_from_previous_run) + self.cool_down_period
                logger.info(
                    f'Backtrack: Applying cooldown from previous run first alert '
                    f'{first_alert_from_previous_run} until {cooldown_until}')

            first_alert_in_this_run = None
            last_alert_ts = None   # most recent timestamp where an alert fired

            # For sliding: the window is mature once ts >= earliest_data_ts + T.
            # earliest_data_ts is the true start of data across ALL cycles (loaded from cache).
            # This ensures maturity works correctly even when T > cycle size.
            current_cycle_first_ts = entity_cond.index[0]
            if cached_earliest_data_ts is not None:
                # Previous cycle recorded the true start — use it
                earliest_data_ts = cached_earliest_data_ts
            elif all_true_ts:
                earliest_data_ts = min(all_true_ts[0], current_cycle_first_ts)
            else:
                earliest_data_ts = current_cycle_first_ts
            # If the cache was populated from a previous cycle, the window is already
            # mature from the very first row of this cycle.
            cache_was_populated = len(cached_true_ts) > 0

            # For tumbling: track the window boundary of the previous row so we know
            # when a window closes.  Seed from cache so cross-cycle boundary detection works.
            prev_window_end = cached_prev_window_end

            # Evaluate every row (not just true-condition rows)
            for ts in entity_cond.index:

                if self.window_type == 'Sliding':
                    # Count true-condition rows in the half-open interval (ts-T, ts]
                    cutoff = ts - self.T
                    window_true_count = sum(1 for t in all_true_ts if cutoff < t <= ts)

                    # Window maturity guard: only evaluate once a full T has elapsed
                    # since the first data point.  If the cache already has data from a
                    # previous cycle the window is considered mature immediately.
                    window_mature = cache_was_populated or (ts >= earliest_data_ts + self.T)

                    logger.debug(f'ts={ts}, window_true_count={window_true_count}, max={self.max_occurrences}, mature={window_mature}')

                    if not window_mature:
                        continue

                    # Check at-most condition and cooldown
                    if window_true_count <= self.max_occurrences and (cooldown_until is None or ts > cooldown_until):
                        logger.debug(f'ALERT fired for {self.alert_name} at {ts}')
                        df.loc[(entity_id, ts), self.alert_name] = True
                        last_alert_ts = ts

                        if is_first_cycle and first_alert_in_this_run is None:
                            first_alert_in_this_run = ts
                            logger.info(f'First alert in this run detected at {ts}')

                        if self.cooldown:
                            cooldown_until = ts + self.cool_down_period
                        else:
                            cooldown_until = ts + self.T
                        logger.debug(f'Sliding: cooldown_until={cooldown_until}')

                else:
                    # Tumbling window: fire at the FIRST ROW of each new window,
                    # evaluating the count of the JUST-CLOSED previous window.
                    freq = f'{int(self.time_window)}{freq_map.get(self.window_time_unit, "min")}'
                    window_start = pd.Timestamp(ts).floor(freq)
                    window_end = window_start + self.T

                    if prev_window_end is None:
                        # First row ever seen — record the boundary, nothing to evaluate yet
                        prev_window_end = window_end
                        logger.debug(f'ts={ts}: first tumbling window boundary set to {window_end}')
                        continue

                    if window_end <= prev_window_end:
                        # Still inside the same tumbling window — nothing to fire yet
                        logger.debug(f'ts={ts}: still in tumbling window ending {prev_window_end}')
                        continue

                    # The window just closed (ts has moved into the next window).
                    # Evaluate the count for the closed window [prev_window_start, prev_window_end).
                    closed_window_start = prev_window_end - self.T
                    closed_window_count = sum(
                        1 for t in all_true_ts
                        if closed_window_start <= t < prev_window_end
                    )
                    logger.debug(f'ts={ts}: tumbling window [{closed_window_start}, {prev_window_end}) closed, count={closed_window_count}, max={self.max_occurrences}')

                    # The alert timestamp is the first row of the NEW window (ts itself)
                    if closed_window_count <= self.max_occurrences and (cooldown_until is None or ts > cooldown_until):
                        logger.debug(f'ALERT fired for {self.alert_name} at {ts} (closed window count={closed_window_count})')
                        df.loc[(entity_id, ts), self.alert_name] = True
                        last_alert_ts = ts

                        if is_first_cycle and first_alert_in_this_run is None:
                            first_alert_in_this_run = ts
                            logger.info(f'First alert in this run detected at {ts}')

                        cooldown_until = window_end + self.cool_down_period if self.cooldown else window_end
                        logger.debug(f'Tumbling: cooldown_until={cooldown_until}')

                    prev_window_end = window_end

            # Determine what true-condition timestamps remain in the window at end of cycle
            # (used by next cycle to seed the window)
            final_prev_window_end = None   # tumbling only: persist for cross-cycle boundary detection
            if len(entity_cond) > 0:
                last_ts = entity_cond.index[-1]
                if self.window_type == 'Sliding':
                    cutoff = last_ts - self.T
                    remaining_true_ts = [t for t in all_true_ts if t > cutoff]
                else:
                    freq = f'{int(self.time_window)}{freq_map.get(self.window_time_unit, "min")}'
                    window_start = pd.Timestamp(last_ts).floor(freq)
                    window_end = window_start + self.T
                    remaining_true_ts = [t for t in all_true_ts if window_start <= t < window_end]
                    # prev_window_end after all rows processed is the window boundary of the last row
                    final_prev_window_end = prev_window_end if prev_window_end is not None else window_end
            else:
                remaining_true_ts = []

            # Check if the last row in this cycle had an alert
            last_ts_had_alert = False
            if len(entity_cond) > 0:
                last_ts_in_cycle = entity_cond.index[-1]
                try:
                    last_status = df.loc[(entity_id, last_ts_in_cycle), self.alert_name]
                    last_status = last_status.iloc[-1] if isinstance(last_status, pd.Series) else last_status
                    last_ts_had_alert = bool(last_status) if not pd.isna(last_status) else False
                except KeyError:
                    last_ts_had_alert = False

            if is_first_cycle:
                first_alert_in_this_run = first_alert_in_this_run if pd.notna(first_alert_in_this_run) else first_alert_from_previous_run

            # earliest_data_ts: persist until the window has matured at least once
            # (i.e. until cooldown_until is set, meaning an alert has fired).
            # Once maturity has been reached, None is fine — all future cycles are mature.
            if cooldown_until is not None:
                persist_earliest_data_ts = None   # maturity already achieved
            else:
                persist_earliest_data_ts = earliest_data_ts

            cache_df.loc[entity_id] = {
                'last_condition_state': entity_cond.iloc[-1] if len(entity_cond) > 0 else None,
                'breach_timestamps': remaining_true_ts,
                'cooldown_until': cooldown_until,
                'first_alert_time': first_alert_in_this_run if is_first_cycle else (
                    cache_df.loc[entity_id, 'first_alert_time'] if entity_id in cache_df.index else None),
                'last_ts_had_alert': last_ts_had_alert if not self.dms.running_with_backtrack else False,
                'prev_window_end': final_prev_window_end,
                'earliest_data_ts': persist_earliest_data_ts,
            }
        self.cache.store_alert_cache(kpi_function_id, cache_df, self.dms.running_with_backtrack)
        return df

    def get_input_items(self):
        items = self.get_expression_items(self.expression)
        return items

    @classmethod
    def build_ui(cls):
        inputs = [
            UIExpression(name='expression',
                         description='Condition expression (e.g., df["temp_c"] > 80)'),
            UISingle(name='max_occurrences', datatype=int,
                     description='Maximum number of occurrences allowed before an alert fires'),
            UISingle(name='time_window', datatype=float,
                     description='Time window duration'),
            UISingle(
                name='window_time_unit',
                datatype=str,
                description='Time unit for the window duration, default is minutes',
                values=['Minutes', 'Hours', 'Days']
            ),
            UISingle(
                name='window_type',
                datatype=str,
                description='Window type: sliding or tumbling',
                values=['Sliding', 'Tumbling'],
            ),
            UISingle(name='cooldown', datatype=int, required=False,
                     description='Minimum time between consecutive alert firings'),
            UISingle(
                name='cooldown_time_unit',
                datatype=str,
                description='Time unit for the cooldown duration, default is minutes',
                values=['Minutes', 'Hours', 'Days'],
                required=False
            ),
        ]
        outputs = [
            UIFunctionOutSingle(name='alert_name', datatype=bool,
                                description='Alert output')
        ]
        return (inputs, outputs)


class AlertByCumulativeDuration(BaseEvent):
    """
    Fire an alert when the total accumulated time during which a condition is True inside a
    time window **T** reaches or exceeds a duration threshold **D** (``cumulative_duration >= D``).

    The function tracks *intervals* of consecutive True rows instead of counting rows.  A True
    interval starts at the first True row of a run and ends at the first non-True row that follows
    (a False row closes the interval at its own timestamp; a NaN row closes it at the last True row).
    A run that is still True is an *open* interval and is evaluated up to the current timestamp
    (Sliding) or clipped at the window end (Tumbling).

    Window types
    ------------
    Tumbling:
        Fixed, clock aligned windows ``[floor(ts, T), floor(ts, T) + T)``.  A window is evaluated once the
        first row with ``ts >= window_end`` arrives.  The alert timestamp is ``window_end``.  Intervals that
        span a boundary are clipped; the open portion continues in the next window.
    Sliding:
        At every row the window ``(ts - T, ts]`` is evaluated.  The alert timestamp is ``ts``.

    Cooldown
    --------
    After an alert fires, further alerts are suppressed while ``alert_ts <= cooldown_until`` where
    ``cooldown_until = alert_ts + cooldown``.  A cooldown of ``0`` disables the cooldown.

    D and T share ``time_unit``; both must be whole numbers with ``0 <= D <= T`` and ``T > 0``.

    State (true intervals, interval in progress, window start, cooldown ...) is persisted per entity in the
    alert cache so that runs which start in one pipeline batch can be completed in a later one.
    """

    _TIME_UNITS = {'minutes': 'minutes', 'hours': 'hours', 'days': 'days'}
    _FLOOR_FREQ = {'minutes': 'min', 'hours': 'h', 'days': 'D'}
    _WINDOW_TYPES = {'tumbling': 'Tumbling', 'sliding': 'Sliding'}
    DEFAULT_COOLDOWN = 0

    # Cache columns (one row per entity)
    _COL_INTERVALS = 'true_intervals'              # flat list [start1, end1, start2, end2, ...]
    _COL_IN_PROGRESS = 'interval_in_progress'
    _COL_WINDOW_START = 'current_window_start'
    _COL_COOLDOWN = 'cooldown_until'
    _COL_FIRST_ALERT = 'first_alert_in_cycle'
    _COL_LAST_TRUE = 'last_true_ts'
    _COL_LAST_TS = 'last_processed_ts'
    _COL_LAST_ALERT = 'last_alert_ts'
    _CACHE_COLUMNS = [_COL_INTERVALS, _COL_IN_PROGRESS, _COL_WINDOW_START, _COL_COOLDOWN, _COL_FIRST_ALERT,
                      _COL_LAST_TRUE, _COL_LAST_TS, _COL_LAST_ALERT]

    def __init__(self, expression, duration_threshold, time_window, time_unit, window_type, alert_name,
                 cooldown=DEFAULT_COOLDOWN, cooldown_unit='minutes', **kwargs):
        self.expression = expression
        self.duration_threshold = self._validate_whole_number('duration_threshold', duration_threshold)
        self.time_window = self._validate_whole_number('time_window', time_window)
        self.time_unit = time_unit
        self.window_type = window_type
        self.alert_name = alert_name
        self.cooldown = self.DEFAULT_COOLDOWN if cooldown is None else cooldown
        self.cooldown_unit = cooldown_unit

        unit = (time_unit or 'minutes').lower()
        if unit not in self._TIME_UNITS:
            raise ValueError(f"AlertByCumulativeDuration: time_unit must be one of Minutes, Hours, Days; got '{time_unit}'")
        self._unit = unit

        wtype = (window_type or 'Sliding').lower()
        if wtype not in self._WINDOW_TYPES:
            raise ValueError(f"AlertByCumulativeDuration: window_type must be Sliding or Tumbling; got '{window_type}'")
        self._window_type = self._WINDOW_TYPES[wtype]

        if self.time_window <= 0:
            raise ValueError('AlertByCumulativeDuration: time_window (T) must be greater than zero')
        if self.duration_threshold < 0:
            raise ValueError('AlertByCumulativeDuration: duration_threshold (D) must not be negative')
        if self.duration_threshold > self.time_window:
            raise ValueError(f'AlertByCumulativeDuration: duration_threshold (D={self.duration_threshold}) '
                             f'must not exceed time_window (T={self.time_window})')

        cd_unit = (cooldown_unit or 'minutes').lower()
        if cd_unit not in self._TIME_UNITS:
            raise ValueError(
                f"AlertByCumulativeDuration: cooldown_unit must be one of minutes, hours, days; got '{cooldown_unit}'")
        if isinstance(self.cooldown, bool) or not isinstance(self.cooldown, (int, float, np.integer, np.floating)) \
                or self.cooldown < 0:
            raise ValueError('AlertByCumulativeDuration: cooldown must be a non-negative number')

        self._D = dt.timedelta(**{unit: self.duration_threshold})
        self._T = dt.timedelta(**{unit: self.time_window})
        self._cooldown_td = dt.timedelta(**{cd_unit: self.cooldown})
        self._floor_freq = f'{self.time_window}{self._FLOOR_FREQ[unit]}'
        self.cache = None
        super().__init__()

    # ------------------------------------------------------------------ #
    #  Helpers                                                             #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _validate_whole_number(name, value):
        if isinstance(value, bool) or value is None:
            raise ValueError(f'AlertByCumulativeDuration: {name} must be a whole number; got {value!r}')
        try:
            as_float = float(value)
        except (TypeError, ValueError):
            raise ValueError(f'AlertByCumulativeDuration: {name} must be a whole number; got {value!r}')
        if not as_float.is_integer():
            raise ValueError(f'AlertByCumulativeDuration: {name} must be a whole number; got {value!r}')
        return int(as_float)

    @staticmethod
    def _to_ts(value):
        """Convert a cached value to pd.Timestamp or None."""
        if value is None:
            return None
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
        return pd.Timestamp(value)

    @staticmethod
    def _overlap(start, end, win_start, win_end):
        """Length of the intersection of [start, end] with [win_start, win_end] (never negative)."""
        overlap = min(end, win_end) - max(start, win_start)
        return overlap if overlap > dt.timedelta(0) else dt.timedelta(0)

    def _cumulative_duration(self, intervals, in_progress, win_start, win_end):
        """Sum of the overlaps of all closed intervals and the open interval with the window."""
        total = dt.timedelta(0)
        for start, end in intervals:
            total += self._overlap(start, end, win_start, win_end)
        if in_progress is not None:
            total += self._overlap(in_progress, win_end, win_start, win_end)
        return total

    def _cooldown_until_after(self, alert_ts):
        return alert_ts + self._cooldown_td if self._cooldown_td > dt.timedelta(0) else None

    @staticmethod
    def _fresh_state():
        return {
            'intervals': [], 'in_progress': None, 'window_start': None, 'cooldown_until': None,
            'first_alert': None, 'last_true': None, 'last_ts': None, 'last_alert': None,
        }

    # ------------------------------------------------------------------ #
    #  Cache (de)serialisation                                             #
    # ------------------------------------------------------------------ #

    def _state_from_cache_row(self, row):
        flat = row.get(self._COL_INTERVALS)
        flat = [] if flat is None or (isinstance(flat, float) and np.isnan(flat)) else list(flat)
        stamps = [self._to_ts(x) for x in flat]
        return {
            'intervals': list(zip(stamps[0::2], stamps[1::2])),
            'in_progress': self._to_ts(row.get(self._COL_IN_PROGRESS)),
            'window_start': self._to_ts(row.get(self._COL_WINDOW_START)),
            'cooldown_until': self._to_ts(row.get(self._COL_COOLDOWN)),
            'first_alert': self._to_ts(row.get(self._COL_FIRST_ALERT)),
            'last_true': self._to_ts(row.get(self._COL_LAST_TRUE)),
            'last_ts': self._to_ts(row.get(self._COL_LAST_TS)),
            'last_alert': self._to_ts(row.get(self._COL_LAST_ALERT)),
        }

    def _cache_row_from_state(self, state):
        flat = [ts for interval in state['intervals'] for ts in interval]
        return {
            self._COL_INTERVALS: flat,
            self._COL_IN_PROGRESS: state['in_progress'],
            self._COL_WINDOW_START: state['window_start'],
            self._COL_COOLDOWN: state['cooldown_until'],
            self._COL_FIRST_ALERT: state['first_alert'],
            self._COL_LAST_TRUE: state['last_true'],
            self._COL_LAST_TS: state['last_ts'],
            self._COL_LAST_ALERT: state['last_alert'],
        }

    # ------------------------------------------------------------------ #
    #  Per-entity state machine                                            #
    # ------------------------------------------------------------------ #

    def _process_entity(self, entity_cond, entity_nan, state):
        """
        Walk the rows of one entity in ascending timestamp order.

        Returns ``(alert_timestamps, state)``.
        """
        intervals = list(state['intervals'])
        in_progress = state['in_progress']
        window_start = state['window_start']
        cooldown_until = state['cooldown_until']
        last_true = state['last_true']
        last_ts = state['last_ts']
        alerts = []
        zero = dt.timedelta(0)

        def fire(alert_ts):
            nonlocal cooldown_until
            alerts.append(alert_ts)
            cooldown_until = self._cooldown_until_after(alert_ts)

        for ts in entity_cond.index:
            ts = pd.Timestamp(ts)
            # Rows that were already processed in a previous batch (overlapping batch boundary) are skipped
            if last_ts is not None and ts <= last_ts:
                continue

            if self._window_type == 'Tumbling':
                if window_start is None:
                    window_start = ts.floor(self._floor_freq)
                # Close every window that ended at or before ts, in chronological order
                while ts >= window_start + self._T:
                    window_end = window_start + self._T
                    if self._D > zero and not intervals and in_progress is None:
                        # Nothing can accumulate in the skipped (empty) windows; jump to the window of ts
                        window_start = ts.floor(self._floor_freq)
                        break
                    duration = self._cumulative_duration(intervals, in_progress, window_start, window_end)
                    if duration >= self._D and (cooldown_until is None or window_end > cooldown_until):
                        fire(window_end)
                    # Discard intervals of the closed window; an open interval continues in the next window
                    intervals = [iv for iv in intervals if iv[1] > window_end]
                    if in_progress is not None and in_progress < window_end:
                        in_progress = window_end
                    window_start = window_end

            # Update interval tracking
            if entity_nan.loc[ts]:
                # NaN breaks a run: the open interval ends at the last True row before the NaN
                if in_progress is not None:
                    end = max(in_progress, last_true) if last_true is not None else in_progress
                    if end > in_progress:
                        intervals.append((in_progress, end))
                    in_progress = None
            elif entity_cond.loc[ts]:
                if in_progress is None:
                    in_progress = ts
                last_true = ts
            elif in_progress is not None:
                if ts > in_progress:
                    intervals.append((in_progress, ts))
                in_progress = None

            if self._window_type == 'Sliding':
                cutoff = ts - self._T
                intervals = [iv for iv in intervals if iv[1] > cutoff]
                duration = self._cumulative_duration(intervals, in_progress, cutoff, ts)
                if duration >= self._D and (cooldown_until is None or ts > cooldown_until):
                    fire(ts)

            last_ts = ts

        # Trim state that can no longer influence a future evaluation
        if last_ts is not None:
            horizon = window_start if self._window_type == 'Tumbling' else last_ts - self._T
            intervals = [iv for iv in intervals if iv[1] > horizon]

        state = dict(state)
        state.update({
            'intervals': intervals, 'in_progress': in_progress,
            'window_start': window_start if self._window_type == 'Tumbling' else None,
            'cooldown_until': cooldown_until, 'last_true': last_true, 'last_ts': last_ts,
        })
        if alerts:
            state['last_alert'] = alerts[-1]
        return alerts, state

    # ------------------------------------------------------------------ #
    #  execute                                                             #
    # ------------------------------------------------------------------ #

    def execute(self, df):
        """
        Evaluate the expression, track True intervals per entity and write ``True`` into
        ``df[alert_name]`` wherever ``cumulative_duration >= D``.  Tumbling alerts are written at the
        window end; if no row exists at that timestamp a synthetic row is added.
        """
        self.cache = dbtables.DBDataCache(self.dms.tenant_id, self.dms.entity_type_id, self.dms.schema,
                                          self.dms.db_connection, self.dms.db_type)
        df = df.copy()
        df[self.alert_name] = None

        try:
            cond = eval(self.expression)
        except Exception as exc:
            raise ValueError(f'AlertByCumulativeDuration: expression evaluation failed - {exc}') from exc
        nan_mask = cond.isna()
        cond = cond.where(~nan_mask, False).astype(bool)
        # A comparison against a missing input yields False, not NaN. Such rows are still "NaN rows":
        # they end the open interval at the last True row instead of at the NaN row itself.
        input_items = [item for item in self.get_input_items() if item in df.columns]
        if input_items:
            nan_mask = nan_mask | (~cond & df[input_items].isna().any(axis=1))

        kpi_function_id = self.dms.data_items.get(self.alert_name).get('kpiFunctionDto').get('kpiFunctionId')
        if not kpi_function_id:
            raise ValueError(f'No KPI_FUNCTION_ID found for alert {self.alert_name}. Cannot persist alert state.')
        if not self.dms.running_with_backtrack:
            self.cache.delete_backtrack_cache(kpi_function_id)
        cache_data = self.cache.retrieve_alert_cache(kpi_function_id, self.dms.running_with_backtrack)

        is_first_cycle = False
        if hasattr(self.dms, 'cycle_id') and self.dms.cycle_id is not None and self.dms.running_with_backtrack:
            is_first_cycle = (self.dms.cycle_id == 1)

        # Previously persisted state of every entity (entities not in this batch are kept untouched)
        cached_states = {}
        if cache_data is not None:
            for entity_id, row in cache_data.to_dict(orient='index').items():
                cached_states[entity_id] = self._state_from_cache_row(row)

        new_states = dict(cached_states)
        alert_events = {}

        for entity_id in df.index.get_level_values('id').unique():
            entity_cond = cond.loc[entity_id]
            if len(entity_cond) == 0:
                continue
            entity_nan = nan_mask.loc[entity_id]
            # One value per timestamp (keep last), chronological order
            entity_cond = entity_cond[~entity_cond.index.duplicated(keep='last')].sort_index()
            entity_nan = entity_nan[~entity_nan.index.duplicated(keep='last')].sort_index()

            previous = cached_states.get(entity_id)
            state = self._fresh_state()
            first_alert_from_previous_run = None
            if previous is not None:
                if is_first_cycle:
                    # Backtrack cycle 1 re-derives the state; only the previous first alert seeds the cooldown
                    first_alert_from_previous_run = previous['first_alert']
                    if first_alert_from_previous_run is not None:
                        state['cooldown_until'] = self._cooldown_until_after(first_alert_from_previous_run)
                else:
                    state = previous

            carried_alert = None
            if (not self.dms.running_with_backtrack and state['last_alert'] is not None
                    and state['last_alert'] >= pd.Timestamp(entity_cond.index[0])):
                # An alert already stored for a timestamp inside this batch must stay True, otherwise the
                # stale-alert handling would resolve it
                carried_alert = state['last_alert']

            alerts, state = self._process_entity(entity_cond, entity_nan, state)
            if is_first_cycle:
                state['first_alert'] = alerts[0] if alerts else first_alert_from_previous_run
            new_states[entity_id] = state

            all_alerts = alerts
            if carried_alert is not None:
                all_alerts.append(carried_alert)
            if all_alerts:
                alert_events[entity_id] = sorted(all_alerts)

        df = self._write_alerts(df, alert_events)

        cache_df = pd.DataFrame.from_dict(
            {eid: self._cache_row_from_state(st) for eid, st in new_states.items()},
            orient='index', columns=self._CACHE_COLUMNS)
        self.cache.store_alert_cache(kpi_function_id, cache_df, self.dms.running_with_backtrack)
        return df

    def _write_alerts(self, df, alert_events):
        """Set the alert column to True at existing rows and append synthetic rows where none exists."""
        synthetic = []
        for entity_id, timestamps in alert_events.items():
            for ts in timestamps:
                if (entity_id, ts) in df.index:
                    df.loc[(entity_id, ts), self.alert_name] = True
                else:
                    synthetic.append((entity_id, ts))
        if synthetic:
            ts_name = df.index.names[1]
            synthetic_df = pd.DataFrame(
                {col: (True if col == self.alert_name else None) for col in df.columns},
                index=pd.MultiIndex.from_tuples(synthetic, names=['id', ts_name]))
            df = pd.concat([df, synthetic_df], sort=False)
        return df

    def get_input_items(self):
        return self.get_expression_items(self.expression)

    @classmethod
    def build_ui(cls):
        inputs = [
            UIExpression(name='expression',
                         description='Condition expression (e.g., df["temp_c"] > 80)'),
            UISingle(name='duration_threshold', datatype=int,
                     description='Duration D (whole number, in time unit). Alert fires when the accumulated '
                                 'duration of the condition within the window is >= D. Must not exceed the window'),
            UISingle(name='time_window', datatype=int,
                     description='Time window T (whole number, in time unit)'),
            UISingle(name='time_unit', datatype=str,
                     description='Time unit for both D and T, default is minutes',
                     values=['Minutes', 'Hours', 'Days']),
            UISingle(name='window_type', datatype=str,
                     description='Window type: sliding or tumbling',
                     values=['Tumbling', 'Sliding']),
            UISingle(name='cooldown', datatype=int, required=False,
                     description='Minimum time between consecutive alert firings, 0 disables cooldown'),
            UISingle(name='cooldown_unit', datatype=str, required=False,
                     description='Time unit for the cooldown, default is minutes',
                     values=['Minutes', 'Hours', 'Days']),
        ]
        outputs = [
            UIFunctionOutSingle(name='alert_name', datatype=bool, description='Output of alert function')
        ]
        return (inputs, outputs)


class AlertExpressionWithFilterExt(AlertExpressionWithFilter):
    """
    Create alerts that are triggered when data values the expression is True
    """

    def __init__(self, expression, dimension_name, dimension_value, pulse_trigger, alert_name, alert_end, **kwargs):
        super().__init__(expression, dimension_name, dimension_value, alert_name, **kwargs)
        if pulse_trigger is None:
            self.pulse_trigger = True
        if alert_end is not None:
            self.alert_end = alert_end

        logger.info('AlertExpressionWithFilterExt  dim: ' + str(dimension_name) + '  exp: ' + str(
            expression) + '  alert: ' + str(alert_name) + '  pulsed: ' + str(pulse_trigger))

    def _calc(self, df):
        """
        unused
        """
        return df

    def execute(self, df):
        df = super().execute(df)
        logger.info('AlertExpressionWithFilterExt  generated columns: ' + str(df.columns))
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingleItem(name='dimension_name', datatype=str))
        inputs.append(UISingle(name='dimension_value', datatype=str, description='Dimension Filter Value'))
        inputs.append(UIExpression(name='expression', description="Define alert expression using pandas systax. \
                                                Example: df['inlet_temperature']>50. ${pressure} will be substituted \
                                                with df['pressure'] before evaluation, ${} with df[<dimension_name>]"))
        inputs.append(
            UISingle(name='pulse_trigger', description="If true only generate alerts on crossing the threshold",
                     datatype=bool))

        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='alert_name', datatype=bool, description='Output of alert function'))
        outputs.append(
            UIFunctionOutSingle(name='alert_end', datatype=dt.datetime, description='End of pulse triggered alert'))
        return (inputs, outputs)


class AlertOutOfRange(BaseEvent):
    """
    Fire alert when metric exceeds an upper threshold or drops below a lower_theshold. Specify at least one threshold.
    """

    def __init__(self, input_item, lower_threshold=None, upper_threshold=None, output_alert_upper=None,
                 output_alert_lower=None, **kwargs):

        self.input_item = input_item
        if lower_threshold is not None:
            lower_threshold = float(lower_threshold)
        self.lower_threshold = lower_threshold
        if upper_threshold is not None:
            upper_threshold = float(upper_threshold)
        self.upper_threshold = upper_threshold

        if output_alert_lower is None:
            self.output_alert_lower = 'output_alert_lower'
        else:
            self.output_alert_lower = output_alert_lower

        if output_alert_upper is None:
            self.output_alert_upper = 'output_alert_upper'
        else:
            self.output_alert_upper = output_alert_upper

        super().__init__()

    def _calc(self, df):
        """
        unused
        """

    def execute(self, df):
        # c = self._entity_type.get_attributes_dict()
        df = df.copy()
        df[self.output_alert_upper] = False
        df[self.output_alert_lower] = False

        if self.lower_threshold is not None:
            df[self.output_alert_lower] = np.where(df[self.input_item] <= self.lower_threshold, True, None)
        if self.upper_threshold is not None:
            df[self.output_alert_upper] = np.where(df[self.input_item] >= self.upper_threshold, True, None)

        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingleItem(name='input_item', datatype=None, description='Item to alert on'))
        inputs.append(UISingle(name='lower_threshold', datatype=float,
                               description='Alert when item value is lower than this value', required=False, ))
        inputs.append(UISingle(name='upper_threshold', datatype=float,
                               description='Alert when item value is higher than this value', required=False, ))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(
            UIFunctionOutSingle(name='output_alert_lower', datatype=bool, description='Output of alert function'))
        outputs.append(
            UIFunctionOutSingle(name='output_alert_upper', datatype=bool, description='Output of alert function'))

        return (inputs, outputs)


class AlertHighValue(BaseEvent):
    """
    Fire alert when metric exceeds an upper threshold'.
    """

    def __init__(self, input_item, upper_threshold=None, alert_name=None, **kwargs):
        self.input_item = input_item
        self.upper_threshold = float(upper_threshold)
        if alert_name is None:
            self.alert_name = 'alert_name'
        else:
            self.alert_name = alert_name

        super().__init__()

    def _calc(self, df):
        """
        unused
        """

    def execute(self, df):
        df = df.copy()
        df[self.alert_name] = np.where(df[self.input_item] >= self.upper_threshold, True, None)
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingleItem(name='input_item', datatype=None, description='Item to alert on'))
        inputs.append(UISingle(name='upper_threshold', datatype=float,
                               description='Alert when item value is higher than this value'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='alert_name', datatype=bool, description='Output of alert function'))
        return (inputs, outputs)

    def _getMetadata(self, df=None, new_df=None, inputs=None, outputs=None, constants=None):
        return self.build_ui()


class AlertLowValue(BaseEvent):
    """
    Fire alert when metric goes below a threshold'.
    """

    def __init__(self, input_item, lower_threshold=None, alert_name=None, **kwargs):
        self.input_item = input_item
        self.lower_threshold = float(lower_threshold)
        if alert_name is None:
            self.alert_name = 'alert_name'
        else:
            self.alert_name = alert_name

        super().__init__()

    def _calc(self, df):
        """
        unused
        """
        return df

    def execute(self, df):
        # c = self._entity_type.get_attributes_dict()
        df = df.copy()
        df[self.alert_name] = np.where(df[self.input_item] <= self.lower_threshold, True, None)
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingleItem(name='input_item', datatype=None, description='Item to alert on'))
        inputs.append(UISingle(name='lower_threshold', datatype=float,
                               description='Alert when item value is lower than this value'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='alert_name', datatype=bool, description='Output of alert function'))
        return (inputs, outputs)


class AutoTest(BaseTransformer):
    """
    Test the results of pipeline execution against a known test dataset.
    The test will compare calculated values with values in the test dataset.
    Discepancies will the written to a test output file.

    Note: This function is experimental
    """

    def __init__(self, test_datset_name, columns_to_test, result_col=None):
        super().__init__()

        self.test_datset_name = test_datset_name
        self.columns_to_test = columns_to_test
        if result_col is None:
            self.result_col = 'test_result'
        else:
            self.result_col = result_col

    def execute(self, df):
        db = self.get_db()
        # bucket = self.get_bucket_name()

        file = db.model_store.retrieve_model(self.test_datset_name)
        logger.debug('AutoTest executed - result in ' + str(file))

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = OrderedDict()
        inputs['test_datset_name'] = UISingle(name='test_datset_name', datatype=str,
                                              description=('Name of cos object containing'
                                                           ' test data. Object is a pickled '
                                                           ' dataframe. Object must be placed '
                                                           ' in the bos_runtime_bucket'))
        inputs['columns_to_test'] = UIMultiItem(name='input_items', datatype=None,
                                                description=('Choose the data items that'
                                                             ' you would like to compare'))
        outputs = OrderedDict()

        return (inputs, outputs)


class Coalesce(BaseTransformer):
    """
    Return first non-null value from a list of data items.
    """

    def __init__(self, data_items, output_item=None):
        super().__init__()
        self.data_items = data_items
        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item

    def execute(self, df):

        if isinstance(self.data_items, str):
            self.data_items = [self.data_items]

        tmp_df = df[[]].copy()
        for data_item in self.data_items:
            if data_item in df.columns:
                tmp_df[data_item] = df[data_item]
            else:
                try:
                    tmp_df[data_item] = df.index.get_level_values(level=data_item)
                except KeyError as ex:
                    raise KeyError(f"Data item {data_item} does not exist in data frame neither as column nor in index.")

        tmp_s = tmp_df[self.data_items].bfill(axis=1).iloc[:, 0]

        df[self.output_item] = pd.to_numeric(tmp_s, errors='coerce')

        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem('data_items'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle('output_item', datatype=float))

        return (inputs, outputs)


class CoalesceDimension(BaseTransformer):
    """
    Return first non-null value from a list of data items.
    """

    def __init__(self, data_items, output_item=None):
        super().__init__()
        self.data_items = data_items

        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item

    def execute(self, df):

        if isinstance(self.data_items, str):
            self.data_items = [self.data_items]

        tmp_df = df[[]].copy()
        for data_item in self.data_items:
            if data_item in df.columns:
                tmp_df[data_item] = df[data_item]
            else:
                try:
                    tmp_df[data_item] = df.index.get_level_values(level=data_item)
                except KeyError as ex:
                    raise KeyError(f"Data item {data_item} does not exist in data frame neither as column nor in index.")

        tmp_s = tmp_df[self.data_items].bfill(axis=1).iloc[:, 0]

        df[self.output_item] = pd.to_numeric(tmp_s, errors='coerce')

        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem('data_items'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle('output_item', datatype=str, tags=['DIMENSION']))

        return (inputs, outputs)


class ConditionalItems(BaseTransformer):
    """
    Return null unless a condition is met.
    eg. if df["sensor_is_valid"]==True then deliver the value of df["temperature"] else deliver Null
    """

    def __init__(self, conditional_expression, conditional_items, output_items=None):

        super().__init__()
        self.conditional_expression = self.parse_expression(conditional_expression)
        self.conditional_items = conditional_items
        if output_items is None:
            output_items = ['conditional_%s' % x for x in conditional_items]
        self.output_items = output_items

    def execute(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        df = df.copy()
        result = eval(self.conditional_expression)
        for i, o in enumerate(self.conditional_items):
            df[self.output_items[i]] = np.where(result, df[o], None)
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIExpression(name='conditional_expression',
                                   description="expression that returns a True/False value, eg. if df['sensor_is_valid']==True"))
        inputs.append(UIMultiItem(name='conditional_items', datatype=None,
                                  description='Data items that have conditional values, e.g. temp and pressure'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(
            UIFunctionOutMulti(name='output_items', cardinality_from='conditional_items', is_datatype_derived=False,
                               description='Function output items'))

        return (inputs, outputs)

    def get_input_items(self):
        items = self.get_expression_items(self.conditional_expression)
        return items


class DateDifference(BaseTransformer):
    """
    Calculate the difference between two date data items in days,ie: ie date_2 - date_1
    """

    def __init__(self, date_1=None, date_2=None, num_days=None):

        super().__init__()
        self.date_1 = date_1
        self.date_2 = date_2
        if num_days is None:
            self.num_days = 'num_days'
        else:
            self.num_days = num_days

    def execute(self, df):

        if self.date_1 is None or self.date_1 == self._entity_type._timestamp:
            ds_1 = self.get_timestamp_series(df)
            ds_1 = pd.to_datetime(ds_1)
        else:
            ds_1 = df[self.date_1]

        if self.date_2 is None or self.date_2 == self._entity_type._timestamp:
            ds_2 = self.get_timestamp_series(df)
            ds_2 = pd.to_datetime(ds_2)
        else:
            ds_2 = df[self.date_2]

        df[self.num_days] = (ds_2 - ds_1).dt.total_seconds() / (60 * 60 * 24)

        return df

    @classmethod
    def build_ui(cls):
        """
        Registration metadata
        """
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingleItem(name='date_1', datatype=dt.datetime, required=False,
                                   description=('Date data item. Use timestamp'
                                                ' if no date specified')))
        inputs.append(UISingleItem(name='date_2', datatype=dt.datetime, required=False,
                                   description=('Date data item. Use timestamp'
                                                ' if no date specified')))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='num_days', datatype=float, description='Number of days'))

        return (inputs, outputs)


class DateDifferenceConstant(BaseTransformer):
    """
    Calculate the difference between a data item and a constant_date,
    ie: ie constant_date - date_1
    """

    def __init__(self, date_1, date_constant, num_days=None):

        super().__init__()
        self.date_1 = date_1
        self.date_constant = date_constant
        if num_days is None:
            self.num_days = 'num_days'
        else:
            self.num_days = num_days

    def execute(self, df):

        if self.date_1 is None or self.date_1 == self._entity_type._timestamp:
            ds_1 = self.get_timestamp_series(df)
            ds_1 = pd.to_datetime(ds_1)
        else:
            ds_1 = df[self.date_1]

        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        constant_value = c[self.date_constant]
        ds_2 = pd.Series(data=constant_value, index=df.index)
        ds_2 = pd.to_datetime(ds_2)
        df[self.num_days] = (ds_2 - ds_1).dt.total_seconds() / (60 * 60 * 24)

        return df

    @classmethod
    def build_ui(cls):
        """
        Registration metadata
        """
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingleItem(name='date_1', datatype=dt.datetime, required=False,
                                   description=('Date data item. Use timestamp'
                                                ' if no date specified')))
        inputs.append(UISingle(name='date_constant', datatype=str, description='Name of datetime constant'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='num_days', datatype=float, description='Number of days'))

        return (inputs, outputs)


class DatabaseLookup(BaseDatabaseLookup):
    """
    Lookup columns from a database table. The lookup is time invariant. Lookup key column names
    must match data items names. Example: Lookup EmployeeCount and Country from a Company lookup
    table that is keyed on country_code.
    """

    # create the table and populate it using the data dict
    _auto_create_lookup_table = False

    def __init__(self, lookup_table_name, lookup_keys, lookup_items, parse_dates=None, output_items=None):
        super().__init__(lookup_table_name=lookup_table_name, lookup_keys=lookup_keys, lookup_items=lookup_items,
                         parse_dates=parse_dates, output_items=output_items)

    @classmethod
    def build_ui(cls):
        """
        Registration metadata
        """
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(
            UISingle(name='lookup_table_name', datatype=str, description='Table name to perform lookup against')),
        inputs.append(UIMulti(name='lookup_keys', datatype=str, description='Data items to use as a key to the lookup'))
        inputs.append(UIMulti(name='lookup_items', datatype=str, description='columns to return from the lookup')),
        inputs.append(UIMulti(name='parse_dates', datatype=str, description='columns that should be converted to dates',
                              required=False))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(
            UIFunctionOutMulti(name='output_items', cardinality_from='lookup_items', is_datatype_derived=False,
                               description='Function output items', tags=['DIMENSION']))
        return (inputs, outputs)

    def get_item_values(self, arg, db):
        raise NotImplementedError('No items values available for generic database lookup function. \
                                   Implement a specific one for each table to define item values. ')


class NoDataAlert(BaseEvent):
    """
    Trigger an alert when no data arrives for a device across ALL metrics for a continuous duration.
    """

    def _create_timedelta(self, value, unit_str):
        unit = unit_str.lower() if unit_str else 'minutes'
        return dt.timedelta(**{unit: value})

    def __init__(self, duration, duration_unit, cooldown=None, cooldown_unit=None,
                 input_item=None, alert_name='no_data_alert', **kwargs):

        self.duration = duration
        self.duration_unit = duration_unit
        self.cooldown = cooldown
        self.cooldown_unit = cooldown_unit
        self.input_item = input_item
        self.alert_name = alert_name

        # Convert duration to timedelta
        self.duration_timedelta = self._create_timedelta(self.duration, self.duration_unit)
        # Convert cooldown to timedelta
        if self.cooldown is not None and self.cooldown > 0:
             self.cooldown_timedelta = self._create_timedelta(self.cooldown, self.cooldown_unit)
        else:
            self.cooldown_timedelta = self.duration_timedelta

        self.cache = None
        super().__init__()

    def execute(self, df, start_ts=None, end_ts=None, entities=None):
        """Execute NoDataAtAllAlert"""
        logger.info(f"Execution started for NoDataAlert for KPI {self.alert_name}")
        kpi_function_id = self.dms.data_items.get(self.alert_name).get('kpiFunctionDto').get('kpiFunctionId')
        if not kpi_function_id:
            raise ValueError(f'Not found KPI_FUNCTION_ID for alert {self.alert_name}.')
        if self.dms.entity_type_type != 'DEVICE_TYPE' and self.input_item is None:
            raise ValueError(f'Validation Error: The input_item parameter is required for NoDataAlert {self.alert_name} on hierarchy levels. Please select a input_item.')

        self.cache = dbtables.DBDataCache(self.dms.tenant_id, self.dms.entity_type_id, self.dms.schema,self.dms.db_connection, self.dms.db_type)
        if not self.dms.running_with_backtrack:
            self.cache.delete_backtrack_cache(kpi_function_id)
        cache_df = self._initialize_cache(kpi_function_id)

        # Initialize alert column in dataframe
        if self.alert_name not in df.columns:
            df[self.alert_name] = None

        # Get device metrics to monitor
        if self.input_item is not None:
            metrics_to_monitor =  [self.input_item]
        else:
            all_metrics = self.dms.data_items.get_names(['METRIC'])
            system_columns = {'DEFAULT_TIMESTAMP_UTC', 'ENTITY_ID', 'RCV_TIMESTAMP_UTC'}
            metrics_to_monitor = [m for m in all_metrics if m not in system_columns]

        # Get all devices to process
        devices_in_current_df = set(df.index.get_level_values('id').unique()) if not df.empty else set()
        devices_in_cache = set(cache_df.index.unique()) if cache_df is not None and not cache_df.empty else set()
        devices_from_entities = set(entities) if entities else set()
        all_devices = devices_in_current_df | devices_in_cache | devices_from_entities

        if len(all_devices) == 0:
            logger.info("deviceType does not have any devices")
            return df

        is_first_cycle = False
        if hasattr(self.dms, 'cycle_id') and self.dms.cycle_id is not None and self.dms.running_with_backtrack:
            is_first_cycle = (self.dms.cycle_id == 1)
            logger.debug(f'Current cycle: {self.dms.cycle_id}, is_first_cycle: {is_first_cycle}')

        # Process each device
        for device_id in all_devices:

            logger.debug(f"Processing device: {device_id}")
            is_cached_device = device_id in  devices_in_cache
            has_current_data = device_id in devices_in_current_df
            device_registration_time = None
            first_alert_from_previous_run = None
            if self.dms.entity_type_type != 'DEVICE_TYPE' and (cache_df.empty or self.dms.running_with_backtrack):
                device_registration_time = self._get_resource_registration_time(device_id)
            elif (cache_df.empty or self.dms.running_with_backtrack or not is_cached_device) and self.dms.entity_type_type == 'DEVICE_TYPE':
                device_registration_time = self._get_device_registration_time(device_id)

            # Load cache for this device
            if is_cached_device:
                # Device-metric exists in cache - load previous state
                last_event_timestamp = cache_df.loc[device_id, 'last_event_timestamp']
                cooldown_until = cache_df.loc[device_id, 'cooldown_until']
                if is_first_cycle:
                    first_alert_from_previous_run = cache_df.loc[device_id, 'first_alert_time']
            else:
                # New device-metric combination, no cache
                last_event_timestamp = None
                cooldown_until = None


            first_alert_in_this_run = None
            # During backtrack first cycle with previous alert, apply cooldown
            if self.dms.running_with_backtrack and is_first_cycle and first_alert_from_previous_run is not None and pd.notna(first_alert_from_previous_run) and self.cooldown:
                        no_data_condition = ( df.empty or ( self.input_item is not None and ( self.input_item not in df.columns or df[self.input_item].isna().all())))
                        if no_data_condition and last_event_timestamp is not None:
                            cooldown_until =  pd.Timestamp(last_event_timestamp) + self.duration_timedelta + self.cooldown_timedelta
                        else:
                            cooldown_until = pd.Timestamp(first_alert_from_previous_run) + self.cooldown_timedelta

            logger.info(f'Backtrack: Applying cooldown from previous run first alert {first_alert_from_previous_run} until {cooldown_until} last_event_timestamp {last_event_timestamp}')

            if has_current_data:
                df, last_event_timestamp, cooldown_until, first_alert_in_this_run =  self._process_device_with_data(df, device_id, last_event_timestamp, cooldown_until,
                                                      metrics_to_monitor, device_registration_time, start_ts, end_ts, is_first_cycle, first_alert_in_this_run, first_alert_from_previous_run)
            else:
                df, last_event_timestamp, cooldown_until, first_alert_in_this_run =  self._process_device_without_data(df, device_id,last_event_timestamp, cooldown_until,
                                                         metrics_to_monitor, device_registration_time, start_ts, end_ts, is_first_cycle, first_alert_in_this_run, first_alert_from_previous_run)

            # Update cache for device
            if is_first_cycle and first_alert_from_previous_run is not None and pd.notna(first_alert_from_previous_run) and first_alert_in_this_run is not None and pd.notna(first_alert_in_this_run):
                first_alert_in_this_run = min(first_alert_from_previous_run, first_alert_in_this_run)
            cache_df.at[device_id, 'last_event_timestamp'] = last_event_timestamp
            cache_df.at[device_id, 'cooldown_until'] = cooldown_until
            if is_first_cycle:
                cache_df.at[device_id, 'first_alert_time'] = first_alert_in_this_run
            elif is_cached_device and device_id in cache_df.index:
                cache_df.at[device_id, 'first_alert_time'] = cache_df.loc[device_id, 'first_alert_time']
            else:
                cache_df.at[device_id, 'first_alert_time'] = None

        # Store updated cache
        self.cache.store_alert_cache(kpi_function_id, cache_df, self.dms.running_with_backtrack)
        return df

    def _collect_metric_timestamps(self, device_df, metrics_to_monitor):
        """Collect timestamps where ANY metric has data"""
        all_data_timestamps = set()
        per_metric_timestamps = {}

        if device_df is not None:
            for metric_name in metrics_to_monitor:
                if metric_name in device_df.columns:
                    metric_data = device_df[metric_name].dropna()
                    if not metric_data.empty:
                        metric_ts_list = metric_data.index.tolist()
                        all_data_timestamps.update(metric_ts_list)
                        per_metric_timestamps[metric_name] = set(metric_ts_list)

        return sorted(list(all_data_timestamps)), per_metric_timestamps

    def _process_device_without_data(self, df, device_id, last_event_timestamp,cooldown_until,
    metrics_to_monitor, device_registration_time, start_ts, end_ts, is_first_cycle, first_alert_in_this_run, first_alert_from_previous_run):
        """Process a metric that has no data in current batch
        """
        logger.info( f"Device : {device_id} has no data in current batch")
        # Get last event timestamp if not in cache
        now = self.dms.launch_date
        if (last_event_timestamp is None or pd.isna(last_event_timestamp)) and self.dms.entity_type_type == 'DEVICE_TYPE':
            last_event_timestamp = self._get_last_event_from_database(device_id, metrics_to_monitor)

            if last_event_timestamp is None:
                last_event_timestamp = device_registration_time
                if last_event_timestamp is None:
                    logger.warning(f"Device {device_id}: Not found in DEVICE_LIST, skipping")
                    df.loc[device_id, self.alert_name] = None
                    return df, None, None, first_alert_in_this_run  # skip=True

        # Determine gap measurement start time
        gap_measurement_start_time = self._get_gap_measurement_start_time(start_ts, last_event_timestamp, device_registration_time)
        alert_threshold = now + self.duration_timedelta if gap_measurement_start_time is None else gap_measurement_start_time + self.duration_timedelta
        ts = min(end_ts, now) if end_ts is not None else now
        # Check if threshold passed
        if ts >= alert_threshold:
            already_alerted = cooldown_until is not None and ts <= cooldown_until

            if not already_alerted:
                # Start from alert_threshold (first alert time) or from cooldown_until if we're past it
                if cooldown_until is not None and cooldown_until > alert_threshold:
                    # We had previous alerts, continue from after cooldown
                    next_alert_time = cooldown_until
                else:
                    # First alert or cooldown expired before threshold
                    next_alert_time = alert_threshold

                last_alert_timestamp = None

                while next_alert_time <= ts:
                    df = pd.concat([df, self._create_synthetic_alert_row(device_id, next_alert_time)], sort=False)
                    logger.info(f"ALERT GENERATED: device={device_id}, timestamp={next_alert_time} ")
                    if is_first_cycle and first_alert_in_this_run is None:
                        first_alert_in_this_run = next_alert_time
                        logger.info(f'First alert in this run detected at {next_alert_time}')
                    last_alert_timestamp = next_alert_time
                    next_alert_time += self.cooldown_timedelta


                if last_alert_timestamp is not None:
                    cooldown_until = last_alert_timestamp + self.cooldown_timedelta



        return df, last_event_timestamp, cooldown_until, first_alert_in_this_run

    def _process_device_with_data(self, df, device_id, last_event_timestamp,
                                   cooldown_until,metrics_to_monitor, device_registration_time,  backtrack_start_ts, end_ts,
                                  is_first_cycle, first_alert_in_this_run, first_alert_from_previous_run):
        """Device with data in current batch
        """
        device_df = df.loc[device_id]

        all_data_timestamp, per_metric_timestamps = self._collect_metric_timestamps(device_df, metrics_to_monitor)

        # Check if we actually have any data for monitored metrics
        if not all_data_timestamp:
            # Device exists in batch but has no data for monitored metrics
            # Treat as device without data in df
            logger.info(f"Device {device_id}: Present in batch but no data for monitored metrics")
            return self._process_device_without_data(df, device_id, last_event_timestamp, cooldown_until,
                                                    metrics_to_monitor, device_registration_time, backtrack_start_ts, end_ts, is_first_cycle, first_alert_in_this_run, first_alert_from_previous_run)

        # Check if late data arrived during cooldown period
        if cooldown_until is not None and any(ts < cooldown_until for ts in all_data_timestamp):
            logger.info(f"Device {device_id}: Late data detected during cooldown period, resetting cooldown")
            cooldown_until = None

        last_data_timestamp = all_data_timestamp[-1]

        # Check gap from history to first data
        gap_measurement_start_time = self._get_gap_measurement_start_time(backtrack_start_ts, last_event_timestamp, device_registration_time)
        timestamps_to_check = self._build_timeline(gap_measurement_start_time, all_data_timestamp, end_ts)
        logger.info(f'gap_measurement_start_time : {gap_measurement_start_time}')
        logger.info(f'timestamps_to_check : {timestamps_to_check}')
        df, gaps_detected, cooldown_until, first_alert_in_this_run =  self._check_gaps_all_metrics(df, device_id, timestamps_to_check, per_metric_timestamps,
                                metrics_to_monitor, cooldown_until, is_first_cycle, first_alert_in_this_run)

        # Update last_event_timestamp to latest data in batch
        last_event_timestamp = last_data_timestamp
        # Reset cooldown if no gaps detected
        if not gaps_detected:
            cooldown_until = None
            df.loc[device_id, self.alert_name] = None

        return df, last_event_timestamp, cooldown_until, first_alert_in_this_run

    def _build_timeline(self, gap_measurement_start, sorted_timestamps, end_ts):
        """Build timeline for gap checking"""
        timestamps_to_check = []
        cycle_end_ts  = min(end_ts, self.dms.launch_date) if end_ts is not None else self.dms.launch_date
        if gap_measurement_start is not None:
            timestamps_to_check.append(gap_measurement_start)
        timestamps_to_check.extend(sorted_timestamps)
        timestamps_to_check.append(cycle_end_ts)
        return timestamps_to_check

    def _check_gaps_all_metrics(self, df, device_id, timestamps_to_check, per_metric_timestamps,
                                metrics_to_monitor, cooldown_until, is_first_cycle, first_alert_in_this_run):
        """Check for gaps where ALL metrics have no data"""
        gaps_detected = False

        for i in range(len(timestamps_to_check) - 1):
            gap_start_ts = timestamps_to_check[i]
            gap_end_ts = timestamps_to_check[i + 1]
            gap_duration = gap_end_ts - gap_start_ts

            # Skip this gap if we're still in cooldown period
            if cooldown_until is not None and gap_end_ts <= cooldown_until:
                continue

            if gap_duration >= self.duration_timedelta:
                all_metrics_no_data = self._check_all_metrics_no_data_in_gap(device_id, gap_start_ts, gap_end_ts, per_metric_timestamps, metrics_to_monitor)

                if all_metrics_no_data:
                    df, cooldown_until, detected, first_alert_in_this_run = self._generate_gap_alerts(df, device_id, gap_start_ts, gap_end_ts, cooldown_until, is_first_cycle, first_alert_in_this_run)
                    gaps_detected = gaps_detected or detected

                    # Reset cooldown if gap alert was raised AND there's a subsequent timestamp (indicating data arrival after gap)
                    if detected and i + 2 < len(timestamps_to_check):
                        if cooldown_until is not None:
                            cooldown_until = None  # Clear cooldown since data resumed after the gap
                            logger.info(f"Device {device_id}: At least one metric has data in gap, resetting cooldown")
                # else:
                #     # At least one metric has data, reset cooldown
                #     if cooldown_until is not None:
                #         cooldown_until = None
                #         logger.info(f"Device {device_id}: At least one metric has data in gap, resetting cooldown")

        return df, gaps_detected, cooldown_until, first_alert_in_this_run

    def _check_all_metrics_no_data_in_gap(self, device_id, gap_start_ts, gap_end_ts,
                                         per_metric_timestamps, metrics_to_monitor):
        """Check if ALL metrics have no data in the specified gap"""
        for metric_name in metrics_to_monitor:
            metric_ts_set = per_metric_timestamps.get(metric_name, set())
            has_data_in_gap = any(gap_start_ts < ts < gap_end_ts for ts in metric_ts_set)

            if has_data_in_gap:
                return False  # At least one metric has data

        return True  # All metrics have no data

    def _initialize_cache(self, kpi_function_id):
        """Initialize or load cache"""
        cache_data = None
        cache_data = self.cache.retrieve_alert_cache(kpi_function_id, self.dms.running_with_backtrack)

        if cache_data is None or (hasattr(cache_data, 'empty') and cache_data.empty):
            cache_df = pd.DataFrame(columns=['device_id', 'last_event_timestamp', 'cooldown_until', 'first_alert_time'])
            cache_df.set_index('device_id', inplace=True)
            logger.info("First run - no cache exists")
        else:
            cache_df = cache_data.copy()
            logger.info(f"Cache loaded with {len(cache_df)} devices")

        return cache_df

    def _get_last_event_from_database(self, device_id, metric_name=None):
        """
        Query database for last event timestamp.
        For NoDataAtAllAlert:
        - If metric_name is None: query for ANY data from device (overall device check)
        - If metric_name is provided: query for specific metric data
        """
        try:
            table_name = self.dms.entity_type_obj.table.name
            timestamp_col = self.dms.eventTimestampName
            query = f"SELECT max({timestamp_col}) FROM {self.dms.db.schema}.{table_name} WHERE DEVICEID = '{device_id}';"
            if self.input_item is not None:
                try:
                    data_item_info = self.dms.data_items.get(self.input_item)
                    # Check if it's a derived metric
                    if data_item_info.get('type').upper() == 'DERIVED_METRIC':
                        # Get the table name from metadata
                        table_name = data_item_info.get('sourceTableName').upper()
                        query = f"SELECT max(TIMESTAMP) FROM {self.dms.db.schema}.{table_name} WHERE KEY = '{self.input_item}' AND ENTITY_ID = '{device_id}'"
                    else:
                        if data_item_info and 'columnName' in data_item_info:
                            metric_column = data_item_info['columnName']
                        else:
                            metric_column = self.input_item.upper()
                        query = f"SELECT max({timestamp_col}) FROM {self.dms.db.schema}.{table_name} WHERE {metric_column} IS NOT NULL AND DEVICEID = '{device_id}'"
                except:
                    logging.info("metric name missing in data_item_info")

                logger.info(f"Parameters: device_id={device_id}, metric={metric_name}")
            # Execute query
            result = self.dms.db.read_sql_query(query)

            if result is not None and not result.empty:
                last_timestamp = result.iloc[0, 0]
                if pd.notna(last_timestamp):
                    logger.info(f"Found last_event_timestamp for device {device_id}, metric {metric_name}: {last_timestamp}")
                    return pd.Timestamp(last_timestamp)
                else:
                    return self._get_device_registration_time(device_id)

            logger.warning(f"No data found in database for device {device_id}, metric {metric_name}")
            return None

        except Exception as e:
            logger.error(f"Error querying database for device {device_id}, metric {metric_name}: {str(e)}")
            return None

    def _generate_gap_alerts(self, df, device_id, start_time, end_time,cooldown_until, is_first_cycle, first_alert_in_this_run):
        """Generate alerts for a gap between start_time and end_time
        - First alert at start_time + duration
        - Subsequent alerts every cooldown_period if gap persists
        - Respects existing cooldown_until
        """
        gap_alert_time = start_time + self.duration_timedelta

        if cooldown_until is not None and gap_alert_time <= cooldown_until:
            return df, cooldown_until, False, first_alert_in_this_run

        gaps_detected = False
        if gap_alert_time < end_time:
            gaps_detected = True
            gap_alert_timestamp = gap_alert_time

            while gap_alert_timestamp < end_time:
                df = pd.concat([df, self._create_synthetic_alert_row(device_id, gap_alert_timestamp)], sort=False)
                logger.info(f"ALERT GENERATED: device={device_id}, timestamp={gap_alert_timestamp} ")
                if is_first_cycle and first_alert_in_this_run is None:
                    first_alert_in_this_run = gap_alert_timestamp
                    logger.info(f'First alert in this run detected at {gap_alert_timestamp}')
                cooldown_until = gap_alert_timestamp + self.cooldown_timedelta
                gap_alert_timestamp += self.cooldown_timedelta

                if gap_alert_timestamp >= end_time:
                    break

        return df, cooldown_until, gaps_detected, first_alert_in_this_run

    def _get_device_registration_time(self, device_id):
        """Get device registration time from DEVICE_LIST"""
        try:
            logger.info(f"Quering DB to get device registration time, device_id = {device_id}")
            query, table = self.dms.db.query( 'DEVICE_LIST',  'IOTANALYTICS', column_names=['CREATED_TS'] )

            query = query.filter( self.dms.db.get_column_object(table, 'ENTITY_ID') == device_id,
                self.dms.db.get_column_object(table, 'ENTITY_TYPE_ID') == self.dms.entity_type_id)

            result = self.dms.db.read_sql_query(query.statement)

            if result is not None and not result.empty:
                created_ts = result['created_ts'].iloc[0]
                if pd.notna(created_ts):
                    return pd.Timestamp(created_ts)
            return None
        except Exception as e:
            logger.error(f"Error querying DEVICE_LIST for {device_id}: {str(e)}")
            return None

    def _get_resource_registration_time(self, device_id):
        """Get resource registration time Entity_type"""
        try:
            logger.info(f"Quering DB to get resource registration time, resource_id = {self.dms.entity_type_id}")
            query, table = self.dms.db.query( 'ENTITY_TYPE',  'IOTANALYTICS', column_names=['CREATED_TS'] )

            query = query.filter( self.dms.db.get_column_object(table, 'ENTITY_TYPE_ID') == self.dms.entity_type_id)

            result = self.dms.db.read_sql_query(query.statement)

            if result is not None and not result.empty:
                created_ts = result['created_ts'].iloc[0]
                if pd.notna(created_ts):
                    return pd.Timestamp(created_ts)
            return None
        except Exception as e:
            logger.error(f"Error querying ENTITY_TYPE for {device_id}: {str(e)}")
            return None

    def _get_gap_measurement_start_time(self, backtrack_start_ts, last_event_timestamp, device_registration_time):
        """Determine starting point for gap measurement"""
        # Prioritize last_event_timestamp if available (most recent data point)
        if last_event_timestamp is not None and pd.notna(last_event_timestamp):
            logger.info(f"nodata calculation started from last_event_timestamp : {last_event_timestamp}")
            return last_event_timestamp
        if backtrack_start_ts is not None:
            return max(backtrack_start_ts, device_registration_time) if device_registration_time is not None else backtrack_start_ts
        return device_registration_time

    def _create_synthetic_alert_row(self, device_id, alert_timestamp):
        """Create synthetic alert row for devices not in current dataframe"""
        synthetic_row = pd.DataFrame({
            self.dms.entityIdColumn: [device_id],
            self.dms.eventTimestampName: [alert_timestamp],
            self.alert_name: [True],
            'entity_id': [device_id]
        })
        synthetic_row.set_index([self.dms.entityIdColumn, self.dms.eventTimestampName], inplace=True)
        synthetic_row.index.names = ['id', self.dms.eventTimestampName]
        return synthetic_row

    def get_input_items(self):
        """Return input items for dependency tracking"""
        if self.input_item is None:
            all_metrics = self.dms.data_items.get_names(['METRIC'])
            system_columns = {'DEFAULT_TIMESTAMP_UTC', 'ENTITY_ID', 'RCV_TIMESTAMP_UTC'}
            return set([m for m in all_metrics if m not in system_columns])
        return set()

    @classmethod
    def build_ui(cls):
        """Build UI configuration"""
        inputs = []
        inputs.append(UISingleItem(
            name='duration',
            datatype=float,
            description='Duration time value',
            required=True))
        inputs.append(UISingleItem(
            name='duration_unit',
            datatype=str,
            description='Duration time unit',
            required=True,
            values=['minutes', 'hours', 'days']))
        inputs.append(UISingleItem(
            name='cooldown',
            datatype=float,
            required=False,
            description='Minimum time between consecutive alert firings'))
        inputs.append(UISingleItem(
            name='cooldown_unit',
            datatype=str,
            description='Cooldown time unit, default is minutes',
            required=False,
            values=['minutes', 'hours', 'days']))
        inputs.append(UISingleItem(
            name='input_item',
            datatype=str,
            description="input_item is optional only for the Device_Type, It is required for all other resource types.",
            output_item='output_items',
            is_output_datatype_derived=False,
            required=False))
        outputs = []
        outputs.append(UIFunctionOutSingle(
            name='nodata_at_all_alert',
            datatype=bool,
            description='Alert when all monitored metrics have no data'))
        return (inputs, outputs)



class SustainedConditionAlert(BaseEvent):
    """
    Fire an alert when a user-defined boolean expression remains continuously
    ``True`` for at least a configured duration **D**.

    Alert firing logic
    ------------------
    - Alert fires at the first row where ``elapsed = ts - condition_start_time >= D``.
    - After the first alert, re-alerts every ``cooldown`` period as long as condition
      stays True.  When ``cooldown`` is not supplied (or ``0``), it defaults to ``D``
    - Any single ``False`` row immediately resets the run timer, cooldown, and
      fired-marker.
    - Synthetic catch-up rows are injected at every expired cooldown boundary that
      fell inside a pipeline gap so no alert is lost between batches.

    State is persisted to ``KPI_DATA_CACHE`` between pipeline batches so a condition
    starting in one batch can satisfy ``D`` in a later one.
    """

    # ------------------------------------------------------------------ #
    #  Cache column name constants                                         #
    # ------------------------------------------------------------------ #
    _COL_CONDITION_START  = 'condition_start_time'
    _COL_LAST_STATE       = 'last_condition_state'
    _COL_COOLDOWN_UNTIL   = 'cooldown_until'
    _COL_LAST_ALERT_FIRED = 'last_alert_fired_at'
    _COL_FIRST_ALERT      = 'first_alert_time'

    # ------------------------------------------------------------------ #
    #  Construction                                                        #
    # ------------------------------------------------------------------ #

    def __init__(self, expression, duration, duration_unit, cooldown=None,
        cooldown_unit='minutes', severity=2, status='New', send_to_manage=False, alert_name='sustained_condition_alert',**kwargs):

        self.expression     = expression
        self.duration       = duration
        self.duration_unit  = duration_unit
        self.cooldown       = cooldown
        self.cooldown_unit  = cooldown_unit
        self.severity       = severity
        self.status         = status
        self.send_to_manage = send_to_manage
        self.alert_name     = alert_name

        self.duration_timedelta = self._build_timedelta(duration, duration_unit)
        if cooldown and cooldown > 0:
            self.cooldown_timedelta = self._build_timedelta(cooldown, cooldown_unit)
        else:
            self.cooldown_timedelta = self.duration_timedelta

        self.cache = None
        super().__init__()

    # ------------------------------------------------------------------ #
    #  execute                                                      #
    # ------------------------------------------------------------------ #

    def execute(self, df):
        """
        Evaluates the boolean expression for every entity in the batch,
        walks each entity's rows in ascending timestamp order, and writes
        ``True`` into ``df[alert_name]`` wherever the sustained-condition
        alert fires.  Per-entity state is loaded from and saved back to the
        ``KPI_CACHE`` table after every batch.
        """
        logger.info('SustainedConditionAlert.execute started for KPI %s', self.alert_name)

        kpi_function_id = self.dms.data_items.get(self.alert_name).get('kpiFunctionDto').get('kpiFunctionId')
        if not kpi_function_id:
            raise ValueError( f'No kpiFunctionId found for alert {self.alert_name}. Cannot persist state.' )

        self.cache = dbtables.DBDataCache( self.dms.tenant_id, self.dms.entity_type_id, self.dms.schema, self.dms.db_connection, self.dms.db_type)
        if not self.dms.running_with_backtrack:
            self.cache.delete_backtrack_cache(kpi_function_id)

        cache_df = self._load_cache(kpi_function_id)

        # Do not mutate the caller's DataFrame
        df = df.copy()
        df[self.alert_name] = None

        # Evaluate the boolean expression once for the whole batch; NaN -> False
        try:
            cond_series = eval(self.expression)  # noqa: S307
        except Exception as exc:
            raise ValueError(f'SustainedConditionAlert: expression evaluation failed — {exc}') from exc

        cond_series = cond_series.fillna(False).astype(bool)

        is_first_cycle = self._is_first_backtrack_cycle()
        logger.debug(f'SustainedConditionAlert: cycle_id={self.dms.cycle_id}')

        # now = pipeline launch time, used for silent-entity catch-up boundary
        _raw_now = getattr(self.dms, 'launch_date', None)
        now = pd.Timestamp(_raw_now) if isinstance(_raw_now, (pd.Timestamp, str)) else (
            pd.Timestamp(_raw_now) if hasattr(_raw_now, 'year') and not callable(_raw_now) else None
        )

        entities_in_batch = set(df.index.get_level_values('id').unique())

        for entity_id in entities_in_batch:
            try:
                entity_cond = cond_series.loc[entity_id]
            except KeyError:
                continue

            if entity_cond.empty:
                continue

            state = self._load_entity_state(cache_df, entity_id, is_first_cycle)
            state, df = self._process_entity(df, entity_id, entity_cond, state, is_first_cycle)
            self._save_entity_state(cache_df, entity_id, state, is_first_cycle)

        # ── Silent-entity catch-up ────────────────────────────────────────
        # Entities absent from this batch whose cached last_condition_state is
        # True are assumed to have remained continuously True since the last
        # batch.  Any cooldown boundaries that expired between the last batch
        # and ``now`` (pipeline launch time) are fired as synthetic alert rows.
        #
        # NOTE: entities that *had* data in this batch are intentionally
        # excluded here.  _process_entity already fired every threshold up to
        # the last real data row.  The gap between that row and ``now`` is at
        # most one pipeline interval (typically minutes), which is always
        # shorter than the configured cooldown (hours).  Calling
        # _process_entity_no_data for batch-processed entities would advance
        # ``cu`` beyond the last real data row and cause the next pipeline
        # run to skip the first cooldown boundary, doubling the effective
        # cooldown period.
        if now is not None:
            for entity_id in cache_df.index:
                if entity_id in entities_in_batch:
                    continue
                state = self._load_entity_state(cache_df, entity_id, is_first_cycle)
                if not state['last_condition_state'] or state['condition_start_time'] is None:
                    continue
                state, df = self._process_entity_no_data(df, entity_id, state, now, is_first_cycle)
                self._save_entity_state(cache_df, entity_id, state, is_first_cycle)

        # Persist updated state after processing all entities
        self.cache.store_alert_cache(kpi_function_id, cache_df, self.dms.running_with_backtrack)

        logger.info('SustainedConditionAlert.execute finished for KPI %s', self.alert_name)
        return df

    # ------------------------------------------------------------------ #
    #  Per-entity state machine                                            #
    # ------------------------------------------------------------------ #

    def _process_entity(self, df, entity_id, entity_cond, state, is_first_cycle):
        """
        Walk ``entity_cond`` rows in ascending timestamp order and fire the
        alert wherever the sustained-condition rule is satisfied.
        """
        cst  = state['condition_start_time']
        lcs  = state['last_condition_state']
        cu   = state['cooldown_until']
        laf  = state['last_alert_fired_at']
        fat  = state['first_alert_in_this_run']
        fapr = state['first_alert_from_previous_run']

        # Deduplicate timestamps — keep the last value for each ts (matches pipeline row order)
        entity_cond = entity_cond[~entity_cond.index.duplicated(keep='last')]
        sorted_ts = sorted(entity_cond.index)

        # Collect all synthetic alert rows here; one concat at the end is far
        # cheaper than hundreds of small concats inside the loops.
        synthetic_alert_ts = []

        def _fire(threshold):
            """Record a fired alert and advance state."""
            nonlocal laf, cu, fat
            synthetic_alert_ts.append(threshold)
            laf = threshold
            cu  = threshold   # next threshold (cu+cd) will be strictly > cu
            if is_first_cycle and fat is None:
                fat = threshold

        # ── Catch-up: fire at cooldown boundaries that expired in a pipeline gap
        #    while condition stayed True.
        # Guards: previous state True, timer running, boundary already passed.
        if (
            lcs
            and cst is not None
            and cu is not None
            and sorted_ts
            and cu < sorted_ts[0]
        ):
            catch_ts = cu + self.cooldown_timedelta  # first un-fired boundary
            while catch_ts < sorted_ts[0]:
                if (catch_ts - cst) >= self.duration_timedelta:
                    _fire(catch_ts)
                    logger.info('CATCH-UP ALERT: entity=%s ts=%s', entity_id, catch_ts)
                    catch_ts = catch_ts + self.cooldown_timedelta
                else:
                    break

        # ── Main per-row loop ──────────────────────────────────────────────
        for ts in sorted_ts:
            is_true: bool = bool(entity_cond.loc[ts])

            if is_true:
                # Start a fresh timer on each True-run entry
                if not lcs or cst is None:
                    cst = ts
                    laf = None  # new run — clear fired marker

                elapsed = ts - cst

                if elapsed >= self.duration_timedelta:
                    # Fire at the exact threshold time (cst+D for first, laf+cd for subsequent).
                    # Firing at the threshold — not at ts — gives precise evenly-spaced
                    # alert timestamps regardless of when the next real data row arrives.
                    next_thr = (laf + self.cooldown_timedelta) if laf is not None else (cst + self.duration_timedelta)
                    while next_thr <= ts:
                        if cu is None or next_thr > cu:
                            _fire(next_thr)
                            logger.info(
                                'ALERT FIRED: entity=%s threshold=%s (data row ts=%s)',
                                entity_id, next_thr, ts,
                            )
                        next_thr = next_thr + self.cooldown_timedelta
            else:
                # False — reset everything immediately
                if cst is not None or cu is not None:
                    logger.debug(
                        'Condition False: entity=%s ts=%s — timer and cooldown cleared',
                        entity_id, ts,
                    )
                cst = None
                cu  = None
                laf = None

            lcs = is_true

        # Append all synthetic rows in a single concat (avoids O(n²) cost)
        if synthetic_alert_ts:
            cols = list(df.columns)
            ts_col = df.index.names[1]
            synthetic_idx = pd.MultiIndex.from_arrays(
                [[entity_id] * len(synthetic_alert_ts), synthetic_alert_ts],
                names=['id', ts_col],
            )
            synthetic_df = pd.DataFrame(
                {col: (True if col == self.alert_name else None)
                 for col in cols},
                index=synthetic_idx,
            )
            df = pd.concat([df, synthetic_df], sort=False)

        # Backtrack: keep the earliest first-alert across runs
        if (
            is_first_cycle
            and fapr is not None and pd.notna(fapr)
            and fat  is not None and pd.notna(fat)
        ):
            fat = min(fapr, fat)

        return {
            'condition_start_time':          cst,
            'last_condition_state':          lcs,
            'cooldown_until':                cu,
            'last_alert_fired_at':           laf,
            'first_alert_in_this_run':       fat,
            'first_alert_from_previous_run': fapr,
        }, df


    def _process_entity_no_data(self, df, entity_id, state, now, is_first_cycle):
        """
        Handle a silent entity — one that has no rows in the current batch but
        whose cached ``last_condition_state`` is ``True``.

        The condition is assumed to have remained continuously True since the last
        batch.  Any cooldown boundaries that expired between the last batch and
        ``now`` (pipeline launch time) are fired as synthetic alert rows.

        Returns (updated_state, df).
        """
        cst = state['condition_start_time']
        laf = state['last_alert_fired_at']
        cu  = state['cooldown_until']
        fat = state['first_alert_in_this_run']
        fapr= state['first_alert_from_previous_run']

        synthetic_alert_ts = []

        def _fire(threshold):
            nonlocal laf, cu, fat
            synthetic_alert_ts.append(threshold)
            laf = threshold
            cu  = threshold
            if is_first_cycle and fat is None:
                fat = threshold

        # First un-fired boundary: cu+cd if we've already fired before, else cst+D
        if cu is not None:
            next_thr = cu + self.cooldown_timedelta
        elif laf is not None:
            next_thr = laf + self.cooldown_timedelta
        else:
            next_thr = cst + self.duration_timedelta

        while next_thr <= now:
            if (next_thr - cst) >= self.duration_timedelta:
                _fire(next_thr)
                logger.info(
                    'SILENT-ENTITY ALERT: entity=%s threshold=%s (no data since last batch)',
                    entity_id, next_thr,
                )
            next_thr = next_thr + self.cooldown_timedelta

        if synthetic_alert_ts:
            ts_col = df.index.names[1] if df.index.nlevels > 1 else 'evt_timestamp'
            synthetic_idx = pd.MultiIndex.from_arrays(
                [[entity_id] * len(synthetic_alert_ts), synthetic_alert_ts],
                names=['id', ts_col],
            )
            cols = list(df.columns)
            synthetic_df = pd.DataFrame(
                {col: (True if col == self.alert_name else None) for col in cols},
                index=synthetic_idx,
            )
            df = pd.concat([df, synthetic_df], sort=False)

        # Backtrack: keep earliest first-alert
        if (
            is_first_cycle
            and fapr is not None and pd.notna(fapr)
            and fat  is not None and pd.notna(fat)
        ):
            fat = min(fapr, fat)

        # last_condition_state stays True — device is still assumed True (silent)
        return {
            'condition_start_time':          cst,
            'last_condition_state':          True,
            'cooldown_until':                cu,
            'last_alert_fired_at':           laf,
            'first_alert_in_this_run':       fat,
            'first_alert_from_previous_run': fapr,
        }, df

    # ------------------------------------------------------------------ #
    #  Cache management                                                    #
    # ------------------------------------------------------------------ #

    def _load_cache(self, kpi_function_id) -> pd.DataFrame:
        """
        Retrieve the cache DataFrame from the store, or create an empty one
        with the correct schema.
        """
        cache_data = self.cache.retrieve_alert_cache(
            kpi_function_id, self.dms.running_with_backtrack
        )
        if cache_data is None or (hasattr(cache_data, 'empty') and cache_data.empty):
            logger.info('SustainedConditionAlert: no cache found — starting fresh.')
            return pd.DataFrame(
                columns=[
                    self._COL_CONDITION_START,
                    self._COL_LAST_STATE,
                    self._COL_COOLDOWN_UNTIL,
                    self._COL_LAST_ALERT_FIRED,
                    self._COL_FIRST_ALERT,
                ]
            )

        cache_df = cache_data.copy()

        if self._COL_LAST_ALERT_FIRED not in cache_df.columns:
            logger.info(
                'SustainedConditionAlert: migrating cache schema — adding %s.',
                self._COL_LAST_ALERT_FIRED,
            )
            cache_df[self._COL_LAST_ALERT_FIRED] = None

        return cache_df

    def _load_entity_state(self, cache_df, entity_id, is_first_cycle) -> dict:
        """
        Extract per-entity state from ``cache_df``.

        Backtrack first-cycle: only ``first_alert_time`` is loaded to seed the
        cooldown; all other run state is re-derived from the batch data.
        Normal mode: full run state is restored.
        """

        lcs  = None
        fapr = None

        if entity_id not in cache_df.index:
            return self._blank_state()

        row = cache_df.loc[entity_id]

        raw = row.get(self._COL_CONDITION_START)
        cst = pd.Timestamp(raw) if raw is not None and pd.notna(raw) else None

        raw = row.get(self._COL_LAST_STATE)
        if raw is not None and not (isinstance(raw, float) and np.isnan(raw)):
            lcs = bool(raw)

        raw = row.get(self._COL_COOLDOWN_UNTIL)
        cu = pd.Timestamp(raw) if raw is not None and pd.notna(raw) else None

        raw = row.get(self._COL_LAST_ALERT_FIRED)
        laf = pd.Timestamp(raw) if raw is not None and pd.notna(raw) else None

        if is_first_cycle:
            raw = row.get(self._COL_FIRST_ALERT)
            if raw is not None and pd.notna(raw):
                fapr = pd.Timestamp(raw)
                cu   = fapr + self.cooldown_timedelta
                logger.info(f'Backtrack first cycle: entity={entity_id} first_alert={fapr} cooldown_until={cu}')

        return {
            'condition_start_time':          cst,
            'last_condition_state':          lcs,
            'cooldown_until':                cu,
            'last_alert_fired_at':           laf,
            'first_alert_in_this_run':       None,
            'first_alert_from_previous_run': fapr,
        }

    def _save_entity_state(self, cache_df, entity_id, state, is_first_cycle):
        """Write entity state into ``cache_df`` in-place."""
        cache_df.loc[entity_id, self._COL_CONDITION_START]  = state['condition_start_time']
        cache_df.loc[entity_id, self._COL_LAST_STATE]       = state['last_condition_state']
        cache_df.loc[entity_id, self._COL_COOLDOWN_UNTIL]   = state['cooldown_until']
        cache_df.loc[entity_id, self._COL_LAST_ALERT_FIRED] = state['last_alert_fired_at']

        if is_first_cycle:
            cache_df.loc[entity_id, self._COL_FIRST_ALERT] = state['first_alert_in_this_run']
        elif (
            entity_id not in cache_df.index
            or self._COL_FIRST_ALERT not in cache_df.columns
            or pd.isna(cache_df.loc[entity_id, self._COL_FIRST_ALERT])
        ):
            cache_df.loc[entity_id, self._COL_FIRST_ALERT] = None
        # else: preserve the existing first_alert_time for this entity

    def _is_first_backtrack_cycle(self) -> bool:
        """Return ``True`` only on the first cycle of a backtrack run."""
        if self.dms.running_with_backtrack and hasattr(self.dms, 'cycle_id') and self.dms.cycle_id is not None:
            result = self.dms.cycle_id == 1
            return result
        return False

    def _blank_state(self) -> dict:
        return {
            'condition_start_time':          None,
            'last_condition_state':          None,
            'cooldown_until':                None,
            'last_alert_fired_at':           None,
            'first_alert_in_this_run':       None,
            'first_alert_from_previous_run': None,
        }

    # ------------------------------------------------------------------ #
    #  Utilities                                                           #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _build_timedelta(value, unit_str) -> dt.timedelta:
        """Convert a numeric value and unit string to a :class:`datetime.timedelta`."""
        unit = (unit_str or 'minutes').lower()
        return dt.timedelta(**{unit: value})

    def get_input_items(self):
        return self.get_expression_items(self.expression)

    # ------------------------------------------------------------------ #
    #  UI metadata                                                         #
    # ------------------------------------------------------------------ #

    @classmethod
    def build_ui(cls):
        inputs = [
            UIExpression(
                name='expression',
                description="Boolean pandas expression. Example: df['temp_c'] > 85",
            ),
            UISingle(
                name='duration',
                datatype=float,
                required=True,
                description='Minimum sustained duration before alert fires (numeric; unit set by duration_unit)',
            ),
            UISingle(
                name='duration_unit',
                datatype=str,
                required=True,
                description='Time unit for the sustained duration D',
                values=['seconds', 'minutes', 'hours', 'days'],
            ),
            UISingle(
                name='cooldown',
                datatype=float,
                required=False,
                description=(
                    'Gap between consecutive alert firings for the same entity. '
                    'Omit or 0 to default to the duration value.'
                ),
            ),
            UISingle(
                name='cooldown_unit',
                datatype=str,
                required=False,
                description='Time unit for the cooldown period (default: minutes)',
                values=['seconds', 'minutes', 'hours', 'days'],
            ),
            UISingle(
                name='severity',
                datatype=int,
                required=False,
                description='Alert severity: 1 = High, 2 = Medium, 3 = Low',
                values=[1, 2, 3],
            ),
            UISingle(
                name='status',
                datatype=str,
                required=False,
                description='Initial alert status when the alert fires',
                values=['New', 'Acknowledged', 'Resolved'],
            ),
            UISingle(
                name='send_to_manage',
                datatype=bool,
                required=False,
                description='When True, forward the fired alert to IBM Maximo Manage',
            ),
        ]
        outputs = [
            UIFunctionOutSingle(
                name='alert_name',
                datatype=bool,
                description='Alert output column — True at timestamps where the sustained condition alert fires',
            )
        ]
        return (inputs, outputs)

class PercentageBasedAlert(BaseEvent):
    """
    Fire an alert when the percentage of valid samples satisfying a boolean
    expression inside a time window of size **time** is greater than or equal to **percentage**.

    Qualification uses exact arithmetic (``breach_count * 100 >= percentage * total_count``).
    Samples whose expression inputs are null/NaN are invalid and excluded from
    both numerator and denominator.  All valid samples sharing a timestamp are
    added before a single evaluation is performed for that timestamp.

    Sliding window
        Window is ``(ts - time, ts]``.  An alert is only emitted once the window is
        complete (``ts - first_sample_time >= time``).  Alert timestamp = ``ts``.
    Tumbling window
        Windows are ``[floor(ts, time), floor(ts, time) + time)``.  A window is finalized
        when a later sample or the batch-end watermark reaches ``window_end``.
        Empty windows are not evaluated.  Alert timestamp = ``window_end``.

    Cooldown: ``cooldown_until = alert_ts + cooldown``; an alert is suppressed
    while ``ts <= cooldown_until``.  Cooldown starts only when an alert fires.

    Samples with a timestamp ``<= last_evaluation_time`` (replays / late data) or
    older than the current tumbling window are dropped and logged.

    State is persisted to ``KPI_DATA_CACHE`` between pipeline batches.
    """

    # Cache columns (also used as keys of the per-entity state dict)
    _F_WINDOW_TS     = 'window_sample_ts'
    _F_WINDOW_FLAGS  = 'window_sample_breach'
    _F_BREACH        = 'breach_count'
    _F_TOTAL         = 'total_count'
    _F_FIRST_SAMPLE  = 'first_sample_time'
    _F_COOLDOWN      = 'cooldown_until'
    _F_LAST_ALERT    = 'last_alert_time'
    _F_LAST_EVAL     = 'last_evaluation_time'
    _F_WIN_START     = 'current_window_start'
    _F_WIN_END       = 'current_window_end'
    _F_FIRST_ALERT   = 'first_alert_time'
    _STATE_FIELDS = [_F_WINDOW_TS, _F_WINDOW_FLAGS, _F_BREACH, _F_TOTAL, _F_FIRST_SAMPLE, _F_COOLDOWN,
                     _F_LAST_ALERT, _F_LAST_EVAL, _F_WIN_START, _F_WIN_END, _F_FIRST_ALERT]

    _VALID_UNITS = ('minutes', 'hours', 'days')

    def __init__(self, expression, percentage, time, time_unit='Minutes', window_type='Sliding', cooldown=0,
                 cooldown_unit='minutes', severity=2, status='New', Create_Alert_In_Manage=False,
                 alert_name='percentage_based_alert', **kwargs):

        self.expression = expression
        self.percentage = percentage
        self.time = time
        self.time_unit = (time_unit or 'minutes').lower()
        self.window_type = (window_type or 'Sliding').capitalize()
        self.cooldown = cooldown or 0
        self.cooldown_unit = (cooldown_unit or 'minutes').lower()
        self.severity = severity
        self.status = status
        self.Create_Alert_In_Manage = Create_Alert_In_Manage
        self.alert_name = alert_name

        if percentage is None or not 0 <= percentage <= 100:
            raise ValueError(f'PercentageBasedAlert: percentage must be between 0 and 100 inclusive, got {percentage}')
        if time is None or time <= 0:
            raise ValueError(f'PercentageBasedAlert: time must be greater than zero, got {time}')
        if self.cooldown < 0:
            raise ValueError(f'PercentageBasedAlert: cooldown must be non-negative, got {cooldown}')
        if self.window_type not in ('Sliding', 'Tumbling'):
            raise ValueError(f'PercentageBasedAlert: window_type must be Sliding or Tumbling, got {window_type}')
        if self.time_unit not in self._VALID_UNITS or self.cooldown_unit not in self._VALID_UNITS:
            raise ValueError(f'PercentageBasedAlert: time units must be one of {self._VALID_UNITS}')

        self._percentage_dec = Decimal(str(percentage))
        self.time_delta = pd.Timedelta(**{self.time_unit: time})
        self.cooldown_timedelta = pd.Timedelta(**{self.cooldown_unit: self.cooldown})
        self._floor_freq = f'{int(self.time_delta.total_seconds())}s'

        self.cache = None
        super().__init__()

    # ------------------------------------------------------------------ #
    #  execute                                                             #
    # ------------------------------------------------------------------ #

    def execute(self, df, start_ts=None, end_ts=None, entities=None):
        logger.info('PercentageBasedAlert.execute started for KPI %s', self.alert_name)

        kpi_function_id = self.dms.data_items.get(self.alert_name).get('kpiFunctionDto').get('kpiFunctionId')
        if not kpi_function_id:
            raise ValueError(f'No kpiFunctionId found for alert {self.alert_name}. Cannot persist state.')

        self.cache = dbtables.DBDataCache(self.dms.tenant_id, self.dms.entity_type_id, self.dms.schema,
                                          self.dms.db_connection, self.dms.db_type)
        if not self.dms.running_with_backtrack:
            self.cache.delete_backtrack_cache(kpi_function_id)

        cache_df = self.cache.retrieve_alert_cache(kpi_function_id, self.dms.running_with_backtrack)
        is_first_cycle = self._is_first_backtrack_cycle()

        df = df.copy()
        df[self.alert_name] = None

        groups = self._build_sample_groups(df)
        global_watermark = self._watermark(end_ts)

        states = {}
        if cache_df is not None and not cache_df.empty:
            for entity_id in cache_df.index:
                states[entity_id] = self._load_entity_state(cache_df, entity_id, is_first_cycle)
        for entity_id in groups:
            if entity_id not in states:
                states[entity_id] = self._blank_state()

        for entity_id, state in states.items():
            entity_groups = groups.get(entity_id, [])
            if not entity_groups and self.window_type == 'Sliding':
                continue  # sliding windows are only evaluated when data arrives

            watermark = global_watermark
            if entity_groups:
                last_ts = entity_groups[-1][0]
                watermark = last_ts if watermark is None else max(watermark, last_ts)

            alerts = []
            if self.window_type == 'Sliding':
                self._process_sliding(entity_id, state, entity_groups, alerts)
            else:
                self._process_tumbling(entity_id, state, entity_groups, watermark, alerts)

            if is_first_cycle:
                candidates = [t for t in (state[self._F_FIRST_ALERT], alerts[0] if alerts else None) if t is not None]
                state[self._F_FIRST_ALERT] = min(candidates) if candidates else None

            if alerts:
                logger.info('PercentageBasedAlert: entity=%s alerts at %s', entity_id, alerts)
                df = self._apply_alerts(df, entity_id, alerts)

        if states:
            out = pd.DataFrame.from_dict(states, orient='index', columns=self._STATE_FIELDS)
            self.cache.store_alert_cache(kpi_function_id, out, self.dms.running_with_backtrack)

        logger.info('PercentageBasedAlert.execute finished for KPI %s', self.alert_name)
        return df

    # ------------------------------------------------------------------ #
    #  Sample preparation                                                  #
    # ------------------------------------------------------------------ #

    def _build_sample_groups(self, df):
        """
        Evaluate the expression and return ``{entity_id: [(ts, breaches, total), ...]}``
        in ascending timestamp order.  Invalid samples are excluded.
        """
        if df.empty:
            return {}

        try:
            result = eval(self.expression)  # noqa: S307
        except Exception as exc:
            raise ValueError(f'PercentageBasedAlert: expression evaluation failed — {exc}') from exc
        if not isinstance(result, pd.Series):
            result = pd.Series(result, index=df.index)

        valid = result.notna().to_numpy()
        items = [i for i in self.get_expression_items(self.expression) if i in df.columns]
        if items:
            valid = valid & df[items].notna().all(axis=1).to_numpy()
        breach = result.where(valid, False).astype(bool).to_numpy().astype(int)

        frame = pd.DataFrame({
            'id': df.index.get_level_values(0),
            'ts': df.index.get_level_values(1),
            'breach': breach,
        })[valid]
        if frame.empty:
            return {}

        agg = frame.groupby(['id', 'ts'])['breach'].agg(['sum', 'count']).reset_index()
        groups = {}
        for entity_id, sub in agg.groupby('id', sort=False):
            groups[entity_id] = list(zip(sub['ts'], sub['sum'].astype(int), sub['count'].astype(int)))
        return groups

    def _watermark(self, end_ts):
        raw = getattr(self.dms, 'launch_date', None)
        if raw is None or callable(raw):
            return None
        watermark = pd.Timestamp(raw)
        if end_ts is not None:
            watermark = min(watermark, pd.Timestamp(end_ts))
        return watermark

    # ------------------------------------------------------------------ #
    #  Window processing                                                   #
    # ------------------------------------------------------------------ #

    def _process_sliding(self, entity_id, state, groups, alerts):
        ts_list = state[self._F_WINDOW_TS]
        flags = state[self._F_WINDOW_FLAGS]

        for ts, breaches, total in groups:
            last_eval = state[self._F_LAST_EVAL]
            if last_eval is not None and ts <= last_eval:
                logger.warning('PercentageBasedAlert: entity=%s dropped late/replayed samples at %s '
                               '(last evaluation %s)', entity_id, ts, last_eval)
                continue

            # Remove expired samples: timestamp <= ts - time
            expired = bisect.bisect_right(ts_list, ts - self.time_delta)
            if expired:
                state[self._F_BREACH] -= sum(flags[:expired])
                state[self._F_TOTAL] -= expired
                del ts_list[:expired]
                del flags[:expired]

            ts_list.extend([ts] * total)
            flags.extend([1] * breaches + [0] * (total - breaches))
            state[self._F_BREACH] += breaches
            state[self._F_TOTAL] += total
            if state[self._F_FIRST_SAMPLE] is None:
                state[self._F_FIRST_SAMPLE] = ts
            state[self._F_LAST_EVAL] = ts

            window_complete = (ts - state[self._F_FIRST_SAMPLE]) >= self.time_delta
            if (window_complete
                    and self._qualifies(state[self._F_BREACH], state[self._F_TOTAL])
                    and not self._cooldown_active(state, ts)):
                self._fire(state, ts, alerts)

    def _process_tumbling(self, entity_id, state, groups, watermark, alerts):
        for ts, breaches, total in groups:
            last_eval = state[self._F_LAST_EVAL]
            window_start = state[self._F_WIN_START]
            if (last_eval is not None and ts <= last_eval) or (window_start is not None and ts < window_start):
                logger.warning('PercentageBasedAlert: entity=%s dropped late/replayed samples at %s', entity_id, ts)
                continue

            if state[self._F_WIN_END] is None:
                self._open_window(state, ts)
            elif ts >= state[self._F_WIN_END]:
                self._close_window(state, alerts)
                self._open_window(state, ts)

            state[self._F_BREACH] += breaches
            state[self._F_TOTAL] += total
            if state[self._F_FIRST_SAMPLE] is None:
                state[self._F_FIRST_SAMPLE] = ts
            state[self._F_LAST_EVAL] = ts

        # Finalize every window that the batch-end watermark has reached, in chronological order
        if watermark is not None:
            while state[self._F_WIN_END] is not None and state[self._F_WIN_END] <= watermark:
                self._close_window(state, alerts)
                window_start = state[self._F_WIN_END]
                window_end = window_start + self.time_delta
                if window_end <= watermark:
                    # window is empty here, so skip directly to the one containing the watermark
                    window_start = watermark.floor(self._floor_freq)
                    window_end = window_start + self.time_delta
                state[self._F_WIN_START] = window_start
                state[self._F_WIN_END] = window_end

    def _open_window(self, state, ts):
        window_start = ts.floor(self._floor_freq)
        state[self._F_WIN_START] = window_start
        state[self._F_WIN_END] = window_start + self.time_delta

    def _close_window(self, state, alerts):
        """Evaluate the current tumbling window (if it has valid samples) and clear its counters."""
        window_end = state[self._F_WIN_END]
        if (state[self._F_TOTAL] > 0
                and self._qualifies(state[self._F_BREACH], state[self._F_TOTAL])
                and not self._cooldown_active(state, window_end)):
            self._fire(state, window_end, alerts)
        state[self._F_BREACH] = 0
        state[self._F_TOTAL] = 0

    # ------------------------------------------------------------------ #
    #  Alert helpers                                                       #
    # ------------------------------------------------------------------ #

    def _qualifies(self, breach_count, total_count):
        """``breach_count * 100 >= percentage * total_count`` evaluated without float rounding."""
        return total_count > 0 and Decimal(int(breach_count)) * 100 >= self._percentage_dec * int(total_count)

    @staticmethod
    def _cooldown_active(state, ts):
        cooldown_until = state[PercentageBasedAlert._F_COOLDOWN]
        return cooldown_until is not None and ts <= cooldown_until

    def _fire(self, state, alert_ts, alerts):
        alerts.append(alert_ts)
        state[self._F_LAST_ALERT] = alert_ts
        state[self._F_COOLDOWN] = alert_ts + self.cooldown_timedelta

    def _apply_alerts(self, df, entity_id, alert_ts):
        """Mark existing rows and add synthetic rows (e.g. tumbling window ends) for the alert timestamps."""
        ids = df.index.get_level_values(0)
        timestamps = df.index.get_level_values(1)
        entity_mask = np.asarray(ids == entity_id)
        df.loc[entity_mask & np.asarray(timestamps.isin(alert_ts)), self.alert_name] = True

        existing = set(timestamps[entity_mask])
        new_ts = sorted(t for t in set(alert_ts) if t not in existing)
        if new_ts:
            ts_col = df.index.names[1]
            synthetic_idx = pd.MultiIndex.from_arrays([[entity_id] * len(new_ts), new_ts],
                                                      names=[df.index.names[0], ts_col])
            synthetic_df = pd.DataFrame({col: (True if col == self.alert_name else None) for col in df.columns},
                                        index=synthetic_idx)
            df = pd.concat([df, synthetic_df], sort=False)
        return df

    # ------------------------------------------------------------------ #
    #  Cache management                                                    #
    # ------------------------------------------------------------------ #

    def _blank_state(self):
        state = {field: None for field in self._STATE_FIELDS}
        state[self._F_WINDOW_TS] = []
        state[self._F_WINDOW_FLAGS] = []
        state[self._F_BREACH] = 0
        state[self._F_TOTAL] = 0
        return state

    @staticmethod
    def _to_timestamp(value):
        return pd.Timestamp(value) if value is not None and pd.notna(value) else None

    @staticmethod
    def _to_list(value):
        if value is None or (isinstance(value, float) and np.isnan(value)):
            return []
        return value.tolist() if isinstance(value, np.ndarray) else list(value)

    def _load_entity_state(self, cache_df, entity_id, is_first_cycle):
        """
        Normal mode: restore the full window/alert state.
        Backtrack first cycle: window state is re-derived from scratch; only
        ``first_alert_time`` is loaded to seed the cooldown.
        """
        state = self._blank_state()
        row = cache_df.loc[entity_id]
        first_alert = self._to_timestamp(row.get(self._F_FIRST_ALERT))
        state[self._F_FIRST_ALERT] = first_alert

        if is_first_cycle:
            if first_alert is not None:
                state[self._F_COOLDOWN] = first_alert + self.cooldown_timedelta
                logger.info('Backtrack first cycle: entity=%s first_alert=%s cooldown_until=%s',
                            entity_id, first_alert, state[self._F_COOLDOWN])
            return state

        state[self._F_WINDOW_TS] = [pd.Timestamp(t) for t in self._to_list(row.get(self._F_WINDOW_TS))]
        state[self._F_WINDOW_FLAGS] = [int(f) for f in self._to_list(row.get(self._F_WINDOW_FLAGS))]
        for field in (self._F_FIRST_SAMPLE, self._F_COOLDOWN, self._F_LAST_ALERT, self._F_LAST_EVAL,
                      self._F_WIN_START, self._F_WIN_END):
            state[field] = self._to_timestamp(row.get(field))

        if self.window_type == 'Sliding':
            state[self._F_BREACH] = int(sum(state[self._F_WINDOW_FLAGS]))
            state[self._F_TOTAL] = len(state[self._F_WINDOW_FLAGS])
        else:
            for field in (self._F_BREACH, self._F_TOTAL):
                value = row.get(field)
                state[field] = int(value) if value is not None and pd.notna(value) else 0
        return state

    def _is_first_backtrack_cycle(self) -> bool:
        """Return ``True`` only on the first cycle of a backtrack run."""
        return bool(self.dms.running_with_backtrack and getattr(self.dms, 'cycle_id', None) is not None
                    and self.dms.cycle_id == 1)

    # ------------------------------------------------------------------ #
    #  UI metadata                                                         #
    # ------------------------------------------------------------------ #

    def get_input_items(self):
        return self.get_expression_items(self.expression)

    @classmethod
    def build_ui(cls):
        inputs = [
            UIExpression(name='expression',
                         description="Boolean pandas expression. Example: df['noise_level'] > 60"),
            UISingle(name='percentage', datatype=float, required=True,
                     description='Required breach percentage (0-100). Alert qualifies when actual percentage >= this value'),
            UISingle(name='time', datatype=float, required=True,
                     description='Size of the evaluation time window (unit set by time_unit)'),
            UISingle(name='time_unit', datatype=str, required=True,
                     description='Time unit for time, default is Minutes', values=['Minutes', 'Hours', 'Days']),
            UISingle(name='window_type', datatype=str, required=False,
                     description='Window type: Sliding (default) or Tumbling', values=['Sliding', 'Tumbling']),
            UISingle(name='cooldown', datatype=float, required=False,
                     description='Minimum interval between consecutive alert firings. 0 disables cooldown'),
            UISingle(name='cooldown_unit', datatype=str, required=False,
                     description='Time unit for the cooldown, default is minutes',
                     values=['minutes', 'hours', 'days']),
            UISingle(name='severity', datatype=int, required=False,
                     description='Alert severity: 1 = High, 2 = Medium, 3 = Low', values=[1, 2, 3]),
            UISingle(name='status', datatype=str, required=False,
                     description='Initial alert status when the alert fires',
                     values=['New', 'Acknowledged', 'Resolved']),
            UISingle(name='Create_Alert_In_Manage', datatype=bool, required=False,
                     description='When True, forward the fired alert to IBM Maximo Manage'),
        ]
        outputs = [
            UIFunctionOutSingle(name='alert_name', datatype=bool,
                                description='Alert output column — True where the percentage-based alert fires')
        ]
        return (inputs, outputs)



class DeleteInputData(BasePreload):
    """
    Delete data from time series input table for entity type
    """

    def __init__(self, dummy_items, older_than_days, output_item=None):
        super().__init__(dummy_items=dummy_items)
        self.older_than_days = older_than_days
        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item

    def execute(self, df=None, start_ts=None, end_ts=None, entities=None):
        entity_type = self.get_entity_type()
        self.get_db().delete_data(table_name=entity_type.name, schema=entity_type._db_schema,
                                  timestamp=entity_type._timestamp, older_than_days=self.older_than_days)
        msg = 'Deleted data for %s' % (self._entity_type.name)
        logger.debug(msg)
        return True

    @classmethod
    def build_ui(cls):
        """
        Registration metadata
        """
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem(name='dummy_items', datatype=None, description='Dummy data items'))
        inputs.append(
            UISingle(name='older_than_days', datatype=float, description='Delete data older than this many days'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool,
                                           description='Returns a status flag of True when executed'))

        return (inputs, outputs)


class DropNull(BaseMetadataProvider):
    """
    Drop any row that has all null metrics
    """

    def __init__(self, exclude_items, drop_all_null_rows=True, output_item=None):
        if output_item is None:
            output_item = 'drop_nulls'

        kw = {'_custom_exclude_col_from_auto_drop_nulls': exclude_items, '_drop_all_null_rows': drop_all_null_rows}
        super().__init__(dummy_items=exclude_items, output_item=output_item, **kw)
        self.exclude_items = exclude_items
        self.drop_all_null_rows = drop_all_null_rows

    @classmethod
    def build_ui(cls):
        """
        Registration metadata
        """
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem(name='exclude_items', datatype=None,
                                  description='Ignore non-null values in these columns when dropping rows'))
        inputs.append(
            UISingle(name='drop_all_null_rows', datatype=bool, description='Enable or disable drop of all null rows'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool,
                                           description='Returns a status flag of True when executed'))

        return (inputs, outputs)


class EntityDataGenerator(BasePreload):
    """
    Automatically load the entity input data table using new generated data.
    Time series columns defined on the entity data table will be populated
    with random data.

    Optional parameters:

    freq: pandas frequency string. Time series frequency.
    scd_frequency: pandas frequency string.  Dimension change frequency.
    activity_frequency: pandas frequency string. Activity frequency.
    activities = dict keyed on activity name containing list of activities codes
    scds = dict keyes on scd property name containing list of string domain items
    data_item_mean: dict keyed by data item name. Mean value.
    data_item_sd: dict keyed by data item name. Standard deviation.
    data_item_domain: dictionary keyed by data item name. List of values.
    drop_existing: bool. Drop existing input tables and generate new for each run.

    """

    is_data_generator = True
    freq = '5min'
    scd_frequency = '1D'
    activity_frequency = '3D'
    start_entity_id = 73000  # used to build entity ids
    auto_entity_count = 5  # default number of entities to generate data for
    data_item_mean = None
    data_item_sd = None
    data_item_domain = None
    activities = None
    scds = None
    drop_existing = False

    # ids of entities to generate. Change the value of the range() function to change the number of entities

    def __init__(self, ids=None, output_item=None, parameters=None, **kw):

        if output_item is None:
            output_item = 'entity_data_generator'

        if parameters is None:
            parameters = {}
        parameters = {**kw, **parameters}
        self.parameters = parameters
        self.set_params(**parameters)
        super().__init__(dummy_items=[], output_item=output_item)
        if ids is None:
            ids = self.get_entity_ids()
        self.ids = ids

        if self.data_item_mean is None:
            self.data_item_mean = {}
        if self.data_item_sd is None:
            self.data_item_sd = {}
        if self.data_item_domain is None:
            self.data_item_domain = {}
        if self.activities is None:
            self.activities = {}
        if self.scds is None:
            self.scds = {}

    def execute(self, df, start_ts=None, end_ts=None, entities=None):

        # Define simulation related metadata on the entity type

        if entities is None:
            entities = self.ids

        # Add scds
        for key, values in list(self.scds.items()):
            self._entity_type.add_slowly_changing_dimension(key, String(255))
            self.data_item_domain[key] = values

        # Add activities metadata to entity type
        table_name_prefix = self._entity_type.name
        if self._entity_type._metric_table_name is not None:
            table_name_prefix = self._entity_type._metric_table_name
        for key, codes in list(self.activities.items()):
            name = '%s_%s' % (table_name_prefix, key)
            self._entity_type.add_activity_table(name, codes)

        # Generate data

        if start_ts is not None:
            seconds = (dt.datetime.utcnow() - start_ts).total_seconds()
        else:
            seconds = pd.to_timedelta(self.freq).total_seconds()

        df = self._entity_type.generate_data(entities=entities, days=0, seconds=seconds, freq=self.freq,
                                             scd_freq=self.scd_frequency, write=True,
                                             data_item_mean=self.data_item_mean, data_item_sd=self.data_item_sd,
                                             data_item_domain=self.data_item_domain, drop_existing=self.drop_existing)

        self.usage_ = len(df.index)

        return True

    def get_entity_ids(self):
        """
        Generate a list of entity ids
        """
        ids = [str(self.start_entity_id + x) for x in list(range(self.auto_entity_count))]
        return (ids)

    @classmethod
    def build_ui(cls):
        """
        Registration metadata
        """
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(
            UIMulti(name='ids', datatype=str, description='Comma separate list of entity ids, e.g: X902-A01,X902-A03'))
        inputs.append(UIParameters())
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool,
                                           description='Returns a status flag of True when executed'))

        return (inputs, outputs)


class EntityFilter(BaseMetadataProvider):
    """
    Filter data retrieval queries to retrieve only data for the entity ids
    included in the filter
    """

    def __init__(self, entity_list, output_item=None):
        if output_item is None:
            output_item = 'is_filter_set'

        dummy_items = ['deviceid']
        kwargs = {'_entity_filter_list': entity_list}
        super().__init__(dummy_items, output_item=output_item, **kwargs)
        self.entity_list = entity_list

    @classmethod
    def build_ui(cls):
        """
        Registration metadata
        """
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMulti(name='entity_list', datatype=str, description='comma separated list of entity ids'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool,
                                           description='Returns a status flag of True when executed'))

        return (inputs, outputs)


class PythonExpression(BaseTransformer):
    """
    Create a new item from an expression involving other items
    """

    def __init__(self, expression, output_name):
        self.output_name = output_name
        super().__init__()
        # convert single quotes to double
        self.expression = self.parse_expression(expression)
        # registration
        self.constants = ['expression']
        self.outputs = ['output_name']

    def execute(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        df = df.copy()
        requested = list(self.get_input_items())
        msg = self.expression + ' .'
        self.trace_append(msg)
        msg = 'Function requested items: %s . ' % ','.join(requested)
        self.trace_append(msg)
        df[self.output_name] = eval(self.expression)
        return df

    def get_input_items(self):
        items = self.get_expression_items(self.expression)
        return items

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIExpression(name='expression',
                                   description="Define alert expression using pandas systax. Example: df['inlet_temperature']>50"))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_name', datatype=float, description='Output of expression'))

        return (inputs, outputs)


class GetEntityData(BaseDataSource):
    """
    Get time series data from an entity type. Provide the table name for the entity type and
    specify the key column to use for mapping the source entity type to the destination.
    e.g. Add temperature sensor data to a location entity type by selecting a location_id
    as the mapping key on the source entity type

    Note: This function is experimental
    """
    is_deprecated = True

    merge_method = 'outer'
    allow_projection_list_trim = False

    def __init__(self, source_entity_type_name, key_map_column, input_items, output_items=None):
        warnings.warn('GetEntityData is deprecated.', DeprecationWarning)
        self.source_entity_type_name = source_entity_type_name
        self.key_map_column = key_map_column
        super().__init__(input_items=input_items, output_items=output_items)

    def get_data(self, start_ts=None, end_ts=None, entities=None):
        db = self.get_db()
        target = self.get_entity_type()
        # get entity type metadata from the AS API
        source = db.get_entity_type_by_name(self.source_entity_type_name)
        source._checkpoint_by_entity = False
        source._pre_aggregate_time_grain = target._pre_aggregate_time_grain
        source._pre_agg_rules = target._pre_agg_rules
        source._pre_agg_outputs = target._pre_agg_outputs
        cols = [self.key_map_column, source._timestamp]
        cols.extend(self.input_items)
        renamed_cols = [target._entity_id, target._timestamp]
        renamed_cols.extend(self.output_items)
        df = source.get_data(start_ts=start_ts, end_ts=end_ts, entities=entities, columns=cols)
        df = self.rename_cols(df, cols, renamed_cols)

        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingle(name='source_entity_type_name', datatype=str,
                               description="Enter the name of the entity type that you would like to retrieve data from"))
        inputs.append(UISingle(name='key_map_column', datatype=str, description="Enter the name of the column on the source entity type that represents the map \
                                            to the device id of this entity type"))
        inputs.append(UIMulti(name='input_items', datatype=str,
                              description="Comma separated list of data item names to retrieve from the source entity type",
                              output_item='output_items', is_output_datatype_derived=True))
        outputs = []

        return (inputs, outputs)

class IfThenElse(BaseTransformer):
    """
    Set the value of the output_item based on a conditional expression.
    When the conditional expression returns a True value, return the value of the true_expression.

    Example:
    conditional_expression: df['x1'] > 5 * df['x2']
    true expression: df['x2'] * 5
    false expression: 0
    """

    def __init__(self, conditional_expression, true_expression, false_expression, output_item=None):
        super().__init__()
        self.conditional_expression = self.parse_expression(conditional_expression)
        self.true_expression = self.parse_expression(true_expression)
        self.false_expression = self.parse_expression(false_expression)
        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item

    def execute(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        df = df.copy()
        df[self.output_item] = np.where(eval(self.conditional_expression), eval(self.true_expression),
                                        eval(self.false_expression))
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIExpression(name='conditional_expression', description="expression that returns a True/False value, \
                                                eg. if df['temp']>50 then df['temp'] else None"))
        inputs.append(UIExpression(name='true_expression', description="expression when true, eg. df['temp']"))
        inputs.append(UIExpression(name='false_expression', description='expression when false, eg. None'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool, description='Dummy function output'))

        return (inputs, outputs)

    def get_input_items(self):
        items = self.get_expression_items([self.conditional_expression, self.true_expression, self.false_expression])
        return items


class PackageInfo(BaseTransformer):
    """
    Show the version of a list of installed packages. Optionally install packages that are not installed.
    """

    def __init__(self, package_names, add_to_trace=True, install_missing=True, version_output=None):

        self.package_names = package_names
        self.add_to_trace = add_to_trace
        self.install_missing = install_missing
        if version_output is None:
            version_output = ['%s_version' % x for x in package_names]
        self.version_output = version_output
        super().__init__()

    def execute(self, df):
        import importlib
        entity_type = self.get_entity_type()
        df = df.copy()
        for i, p in enumerate(self.package_names):
            ver = ''
            try:
                installed_package = importlib.import_module(p)
            except (BaseException):
                if self.install_missing:
                    entity_type.db.install_package(p)
                    try:
                        installed_package = importlib.import_module(p)
                    except (BaseException):
                        ver = 'Package could not be installed'
                    else:
                        try:
                            ver = 'installed %s' % installed_package.__version__
                        except AttributeError:
                            ver = 'Package has no __version__ attribute'
            else:
                try:
                    ver = installed_package.__version__
                except AttributeError:
                    ver = 'Package has no __version__ attribute'
            df[self.version_output[i]] = ver
            if self.add_to_trace:
                msg = '( %s : %s)' % (p, ver)
                self.trace_append(msg)

        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(
            UIMulti(name='package_names', datatype=str, description='Comma separate list of python package names',
                    output_item='version_output', is_output_datatype_derived=False, output_datatype=str))
        inputs.append(UISingle(name='install_missing', datatype=bool))
        inputs.append(UISingle(name='add_to_trace', datatype=bool))
        # define arguments that behave as function outputs
        outputs = []

        return (inputs, outputs)


class PythonFunction(BaseTransformer):
    """
    Execute a paste-in function. A paste-in function is python function declaration
    code block. The function must be called 'f' and accept two inputs:
    df (a pandas DataFrame) and parameters (a dict that you can use
    to externalize the configuration of the function).

    The function can return a DataFrame,Series,NumpyArray or scalar value.

    Example:
    def f(df,parameters):
        #  generate an 2-D array of random numbers
        output = np.random.normal(1,0.1,len(df.index))
        return output

    Function source may be pasted in or retrieved from Cloud Object Storage.

    PythonFunction is currently experimental.
    """

    function_name = 'f'

    def __init__(self, function_code, input_items, output_item, parameters=None):

        self.function_code = function_code
        self.input_items = input_items
        self.output_item = output_item
        super().__init__()
        if parameters is None:
            parameters = {}

        function_name = parameters.get('function_name', None)
        if function_name is not None:
            self.function_name = function_name

        self.parameters = parameters

    def execute(self, df):

        # function may have already been serialized to cos

        kw = {}

        if not self.function_code.startswith('def '):
            bucket = self.get_bucket_name()
            fn = self._entity_type.db.model_store.retrieve_model(self.function_code)
            kw['source'] = 'cos'
            kw['filename'] = self.function_code
            if fn is None:
                msg = (' Function text does not start with "def ". '
                       ' Function is assumed to located in COS'
                       ' Cant locate function %s in cos. Make sure this '
                       ' function exists in the %s bucket' % (self.function_code, bucket))
                raise RuntimeError(msg)

        else:
            fn = self._entity_type.db.make_function(function_name=self.function_name, function_code=self.function_code)
            kw['source'] = 'paste-in code'
            kw['filename'] = None

        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        kw['input_items'] = self.input_items
        kw['output_item'] = self.output_item
        kw['entity_type'] = self._entity_type
        kw['db'] = self._entity_type.db
        kw['c'] = c
        kw['logger'] = logger
        self.trace_append(msg=self.function_code, log_method=logger.debug, **kw)

        result = fn(df=df, parameters={**kw, **self.parameters})

        df[self.output_item] = result

        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem('input_items'))
        inputs.append(UIText(name='function_code', description='Paste in your function definition'))
        inputs.append(UISingle(name='parameters', datatype=dict, required=False,
                               description='optional parameters specified in json format'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle('output_item', datatype=float))

        return (inputs, outputs)


class RaiseError(BaseTransformer):
    """
    Halt execution of the pipeline raising an error that will be shown. This function is
    useful for testing a pipeline that is running to completion but not delivering the expected results.
    By halting execution of the pipeline you can view useful diagnostic information in an error
    message displayed in the UI.
    """

    def __init__(self, halt_after, abort_execution=True, output_item=None):
        super().__init__()
        self.halt_after = halt_after
        self.abort_execution = abort_execution
        if output_item is None:
            self.output_item = 'pipeline_exception'
        else:
            self.output_item = output_item

    def execute(self, df):
        msg = self.log_df_info(df, 'Prior to raising error')
        self.trace_append(msg)
        msg = 'The calculation was halted deliberately by the IoTRaiseError function. Remove the IoTRaiseError \
               function or disable "abort_execution" in the function configuration. '
        if self.abort_execution:
            raise RuntimeError(msg)

        df[self.output_item] = True
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem(name='halt_after', datatype=None, description='Raise error after calculating items'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool, description='Dummy function output'))

        return (inputs, outputs)


class RandomNoise(BaseTransformer):
    """
    Add random noise to one or more data items
    """

    def __init__(self, input_items, standard_deviation, output_items):
        super().__init__()
        self.input_items = input_items
        self.standard_deviation = standard_deviation
        self.output_items = output_items

    def execute(self, df):
        for i, item in enumerate(self.input_items):
            output = self.output_items[i]
            random_noise = np.random.normal(0, self.standard_deviation, len(df.index))
            df[output] = df[item] + random_noise
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingle(name='standard_deviation', datatype=float, description="Standard deviation of noise"))
        inputs.append(
            UIMultiItem(name='input_items', description="Chose data items to add noise to", output_item='output_items',
                        is_output_datatype_derived=True))
        outputs = []

        return (inputs, outputs)


class RandomUniform(BaseTransformer):
    """
    Generate a uniformally distributed random number.
    """

    def __init__(self, min_value, max_value, output_item=None):
        super().__init__()
        self.min_value = min_value
        self.max_value = max_value
        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item

    def execute(self, df):
        df[self.output_item] = np.random.uniform(self.min_value, self.max_value, len(df.index))
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingle(name='min_value', datatype=float))
        inputs.append(UISingle(name='max_value', datatype=float))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=float, description='Random output'))

        return (inputs, outputs)


class RandomNormal(BaseTransformer):
    """
    Generate a normally distributed random number.
    """

    def __init__(self, mean, standard_deviation, output_item=None):
        super().__init__()
        self.mean = mean
        self.standard_deviation = standard_deviation
        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item

    def execute(self, df):
        df[self.output_item] = np.random.normal(self.mean, self.standard_deviation, len(df.index))
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingle(name='mean', datatype=float))
        inputs.append(UISingle(name='standard_deviation', datatype=float))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=float, description='Random output'))

        return (inputs, outputs)


class RandomNull(BaseTransformer):
    """
    Occassionally replace random values with null values for selected items.
    """

    def __init__(self, input_items, output_items):
        super().__init__()
        self.input_items = input_items
        self.output_items = output_items

    def execute(self, df):
        for counter, item in enumerate(self.input_items):
            choice = np.random.choice([True, False], len(df.index))
            df[self.output_items[counter]] = np.where(choice, None, df[item])

        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(
            UIMultiItem(name='input_items', datatype=None, description='Select items to apply null replacement to',
                        output_item='output_items', is_output_datatype_derived=True, output_datatype=None))
        outputs = []
        return (inputs, outputs)


class RandomChoiceString(BaseTransformer):
    """
    Generate random categorical values.
    """

    def __init__(self, domain_of_values, probabilities=None, output_item=None):
        super().__init__()
        self.domain_of_values = domain_of_values
        self.probabilities = adjust_probabilities(probabilities)
        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item

    def execute(self, df):
        df[self.output_item] = np.random.choice(a=self.domain_of_values, p=self.probabilities, size=len(df.index))
        return df

    @classmethod
    def build_ui(cls):
        #  define arguments that behave as function inputs

        inputs = []
        inputs.append(UIMulti(name='domain_of_values', datatype=str, required=True))
        inputs.append(UIMulti(name='probabilities', datatype=float, required=False))
        #  define arguments that behave as function outputs
        outputs = []
        outputs.append(
            UIFunctionOutSingle(name='output_item', datatype=str, description='Random output', tags=['DIMENSION']))

        return (inputs, outputs)


class RandomDiscreteNumeric(BaseTransformer):
    """
    Generate random discrete numeric values.
    """

    def __init__(self, discrete_values, probabilities=None, output_item=None):
        super().__init__()
        self.discrete_values = discrete_values
        self.probabilities = adjust_probabilities(probabilities)
        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item

    def execute(self, df):
        df[self.output_item] = np.random.choice(a=self.discrete_values, p=self.probabilities, size=len(df.index))

        return df

    @classmethod
    def build_ui(cls):
        #  define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMulti(name='discrete_values', datatype=float))
        inputs.append(UIMulti(name='probabilities', datatype=float, required=False))
        #  define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=float, description='Random output'))

        return (inputs, outputs)


class SaveCosDataFrame(BaseTransformer):
    """
    Serialize dataframe to COS
    """

    def __init__(self, filename=None, columns=None, output_item=None):

        super().__init__()
        if filename is None:
            self.filename = 'job_output_df'
        else:
            self.filename = filename

        self.columns = columns

        if output_item is None:
            self.output_item = 'save_df_result'
        else:
            self.output_item = output_item

    def execute(self, df):

        if self.columns is not None:
            sf = df[self.columns]
        else:
            sf = df
        db = self.get_db()
        bucket = self.get_bucket_name()
        db.cos_save(persisted_object=sf, filename=self.filename, bucket=bucket, binary=True)
        df[self.output_item] = True
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingle(name='filename', datatype=str))
        inputs.append(UIMultiItem(name='columns'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=str, description='Result of save operation'))

        return (inputs, outputs)


class SCDLookup(BaseSCDLookup):
    """
    Lookup an slowly changing dimension property from a scd lookup table containing:
    Start_date, end_date, device_id and property. End dates are not currently used.
    Previous lookup value is assumed to be valid until the next.
    """

    def __init__(self, table_name, output_item=None):
        self.table_name = table_name
        super().__init__(table_name=table_name, output_item=output_item)


class IoTSCDLookupWithDefault(BaseSCDLookupWithDefault):
    """
    Look up an scd property from a scd lookup table containing columns for:
    start_date, end_date, device_id and dimension property.
    If the table does not provide a value for a given time
    the default value is taken.
    """

    def __init__(self, table_name, dimension_name, entity_name, start_name, end_name, default_value, output_item=None):
        super().__init__(table_name=table_name, output_item=output_item, default_value=default_value,
                         dimension_name=dimension_name, entity_name=entity_name, start_name=start_name,
                         end_name=end_name)


class ShiftCalendar(BaseTransformer):
    """
    Generate data for a shift calendar using a shift_definition in the form of a dict keyed on shift_id
    Dict contains a tuple with the start and end hours of the shift expressed as numbers. Example:
          {
               "1": [5.5, 14],
               "2": [14, 21],
               "3": [21, 29.5]
           },
    """

    is_custom_calendar = True
    auto_conform_index = True

    def __init__(self, shift_definition=None, period_start_date=None, period_end_date=None, shift_day=None,
                 shift_id=None):

        if shift_definition is None:
            self.shift_definition = {"1": [5.5, 14], "2": [14, 21], "3": [21, 29.5]}
        else:
            self.shift_definition = shift_definition

        if period_start_date is None:
            self.period_start_date = 'shift_start_date'
        else:
            self.period_start_date = period_start_date

        if period_end_date is None:
            self.period_end_date = 'shift_end_date'
        else:
            self.period_end_date = period_end_date

        if shift_day is None:
            self.shift_day = 'shift_day'
        else:
            self.shift_day = shift_day

        if shift_id is None:
            self.shift_id = 'shift_id'
        else:
            self.shift_id = shift_id

        super().__init__()

    def get_data(self, start_date, end_date):
        if start_date is None:
            raise ValueError('Start date is required when building data for a shift calendar')
        if end_date is None:
            raise ValueError('End date is required when building data for a shift calendar')

        # Subtract a day from start_date and add a day to end_date to provide shift information for the full
        # calendar days at left and right boundary.
        # Example: shift1 = [22:00,10:00], shift2 = [10:00, 22:00], data point = '2019-11-22 23:01:00' ==> data point
        # falls into shift_day '2019-11-23', not '2019-11-22'
        one_day = pd.DateOffset(days=1)
        start_date = start_date.date() - one_day
        end_date = end_date.date() + one_day
        dates = pd.date_range(start=start_date, end=end_date, freq='1D').tolist()
        dfs = []
        for shift_id, start_end in list(self.shift_definition.items()):
            data = {}
            data[self.shift_day] = dates
            data[self.shift_id] = shift_id
            data[self.period_start_date] = [x + dt.timedelta(hours=start_end[0]) for x in dates]
            data[self.period_end_date] = [x + dt.timedelta(hours=start_end[1]) for x in dates]
            dfs.append(pd.DataFrame(data))
        df = pd.concat(dfs)
        df[self.period_start_date] = pd.to_datetime(df[self.period_start_date])
        df[self.period_end_date] = pd.to_datetime(df[self.period_end_date])
        df.sort_values([self.period_start_date], inplace=True)
        return df

    def get_empty_data(self):
        col_types = {self.shift_day: 'datetime64[ns]', self.shift_id: 'float64',
                     self.period_start_date: 'datetime64[ns]', self.period_end_date: 'datetime64[ns]'}

        df = pd.DataFrame(columns=col_types.keys())
        df = df.astype(dtype=col_types)

        return df

    def execute(self, df):

        df = reset_df_index(df, auto_index_name=self.auto_index_name)
        entity_type = self.get_entity_type()
        (df, ts_col) = entity_type.df_sort_timestamp(df)
        start_date = df[ts_col].min()
        end_date = df[ts_col].max()

        if len(df.index) > 0:
            calendar_df = self.get_data(start_date=start_date, end_date=end_date)
            df = pd.merge_asof(left=df, right=calendar_df, left_on=ts_col, right_on=self.period_start_date,
                               direction='backward')

            df = self._entity_type.index_df(df)

        return df

    def get_period_end(self, date):

        df = self.get_data(date, date)
        result = df[self.period_end_date].max()

        return result

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingle(name='shift_definition', datatype=dict, description=''))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='period_start_date', datatype=dt.datetime, tags=['DIMENSION']))
        outputs.append(UIFunctionOutSingle(name='period_end_date', datatype=dt.datetime, tags=['DIMENSION']))
        outputs.append(UIFunctionOutSingle(name='shift_day', datatype=dt.datetime, tags=['DIMENSION']))
        outputs.append(UIFunctionOutSingle(name='shift_id', datatype=int, tags=['DIMENSION']))

        return (inputs, outputs)


class Sleep(BaseTransformer):
    """
    Wait for the designated number of seconds
    """

    def __init__(self, sleep_after, sleep_duration_seconds=None, output_item=None):
        super().__init__()
        self.sleep_after = sleep_after

        if sleep_duration_seconds is None:
            self.sleep_duration_seconds = 30
        else:
            self.sleep_duration_seconds = sleep_duration_seconds

        if output_item is None:
            self.output_item = 'sleep_status'
        else:
            self.output_item = output_item

    def execute(self, df):
        msg = 'Sleep duration: %s. ' % self.sleep_duration_seconds
        self.trace_append(msg)
        time.sleep(self.sleep_duration_seconds)
        df[self.output_item] = True
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(
            UIMultiItem(name='sleep_after', datatype=None, required=False, description='Sleep after calculating items'))
        inputs.append(UISingle(name='sleep_duration_seconds', datatype=float))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool, description='Dummy function output'))

        return (inputs, outputs)


class TraceConstants(BaseTransformer):
    """
    Write the values of available constants to the trace
    """

    def __init__(self, dummy_items=None, output_item=None):
        super().__init__()

        self.dummy_items = dummy_items
        if output_item is None:
            self.output_item = 'trace_written'
        else:
            self.output_item = output_item

    def execute(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        msg = 'entity constants retrieved'
        self.trace_append(msg, **c)

        if c is None or len(c) == 0:
            logger.info("No constants have been defined")
        else:
            logger.info("The list of available constants (name: value):")
            for name, value in c.items():
                logger.info(f"{name:>30}: {str(value)}")

        df[self.output_item] = True
        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem(name='dummy_items', datatype=None, required=False, description='Not required'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool, description='Dummy function output'))

        return (inputs, outputs)


class TimestampCol(BaseTransformer):
    """
    Deliver a data item containing the timestamp
    """

    def __init__(self, dummy_items=None, output_item=None):
        super().__init__()
        self.dummy_items = dummy_items
        if output_item is None:
            self.output_item = 'timestamp_col'
        else:
            self.output_item = output_item

    def execute(self, df):
        ds_1 = self.get_timestamp_series(df)
        ds_1 = pd.to_datetime(ds_1)
        df[self.output_item] = ds_1

        return df

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem(name='dummy_items', datatype=None, required=False, description='Not required'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(
            UIFunctionOutSingle(name='output_item', datatype=dt.datetime, description='Timestamp column name'))

        return (inputs, outputs)


# Renamed functions
IoTExpression = PythonExpression
IoTRandomChoice = RandomChoiceString
IoTRandonNormal = RandomNormal
IoTActivityDuration = ActivityDuration
IoTSCDLookup = SCDLookup
IoTShiftCalendar = ShiftCalendar
IoTAlertHighValue = AlertHighValue
IoTAlertLow = AlertLowValue
IoTAlertExpression = AlertExpression
IoTAlertOutOfRange = AlertOutOfRange
IoTAutoTest = AutoTest
IoTConditionalItems = ConditionalItems
IoTDatabaseLookup = DatabaseLookup
IoTDeleteInputData = DeleteInputData
IoTDropNull = DropNull
IoTEntityFilter = EntityFilter
IoTIfThenElse = IfThenElse
IoTPackageInfo = PackageInfo
IoTRaiseError = RaiseError
IoTSaveCosDataFrame = SaveCosDataFrame
IoTSleep = Sleep
IoTTraceConstants = TraceConstants


# Deprecated functions
class IoTEntityDataGenerator(BasePreload):
    """
    Automatically load the entity input data table using new generated data.
    Time series columns defined on the entity data table will be populated
    with random data.
    """

    is_deprecated = True

    def __init__(self, ids=None, output_item=None):
        self.ids = ids
        if output_item is None:
            self.output_item = 'entity_data_generator'
        else:
            self.output_item = output_item

    def get_replacement(self):
        new = EntityDataGenerator(ids=self.ids, output_item=self.output_item)

        return new


class IoTCalcSettings(BaseMetadataProvider):
    """
    Overide default calculation settings for the entity type
    """

    is_deprecated = True

    def __init__(self, checkpoint_by_entity=False, pre_aggregate_time_grain=None, auto_read_from_ts_table=None,
                 sum_items=None, mean_items=None, min_items=None, max_items=None, count_items=None, sum_outputs=None,
                 mean_outputs=None, min_outputs=None, max_outputs=None, count_outputs=None, output_item=None):

        warnings.warn('IoTCalcSettings is deprecated. Use entity type constants instead of a '
                      'metadata provider to set entity type properties', DeprecationWarning)

        if auto_read_from_ts_table is None:
            auto_read_from_ts_table = True

        if output_item is None:
            output_item = 'output_item'

        # metadata for pre-aggregation:
        # pandas aggregate dict containing a list of aggregates for each item
        self._pre_agg_rules = {}
        # dict containing names of aggregate items produced for each item
        self._pre_agg_outputs = {}
        # assemble these metadata structures
        self._apply_pre_agg_metadata('sum', items=sum_items, outputs=sum_outputs)
        self._apply_pre_agg_metadata('mean', items=mean_items, outputs=mean_outputs)
        self._apply_pre_agg_metadata('min', items=min_items, outputs=min_outputs)
        self._apply_pre_agg_metadata('max', items=max_items, outputs=max_outputs)
        self._apply_pre_agg_metadata('count', items=count_items, outputs=count_outputs)
        # pass metadata to the entity type
        kwargs = {'_checkpoint_by_entity': checkpoint_by_entity, '_pre_aggregate_time_grain': pre_aggregate_time_grain,
                  '_auto_read_from_ts_table': auto_read_from_ts_table, '_pre_agg_rules': self._pre_agg_rules,
                  '_pre_agg_outputs': self._pre_agg_outputs}
        super().__init__(dummy_items=[], output_item=output_item, **kwargs)

    def _apply_pre_agg_metadata(self, aggregate, items, outputs):
        """
        convert UI inputs into a pandas aggregate dictionary and
        a separate dictionary containing names of aggregate items
        """
        if items is not None:
            if outputs is None:
                outputs = ['%s_%s' % (x, aggregate) for x in items]
            for i, item in enumerate(items):
                try:
                    self._pre_agg_rules[item].append(aggregate)
                    self._pre_agg_outputs[item].append(outputs[i])
                except KeyError:
                    self._pre_agg_rules[item] = [aggregate]
                    self._pre_agg_outputs[item] = [outputs[i]]
                except IndexError:
                    msg = 'Metadata for aggregate %s is not defined correctly. Outputs array should match \
                           length of items array.' % aggregate
                    raise ValueError(msg)

        return None

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UISingle(name='auto_read_from_ts_table', datatype=bool, required=False,
                               description='By default, data retrieved is from the designated input table. Use this setting to disable.', ))
        inputs.append(
            UISingle(name='checkpoint_by_entity', datatype=bool, required=False, description='By default a single '))
        inputs.append(UISingle(name='pre_aggregate_time_grain', datatype=str, required=False, description='By default, data is retrieved at the input grain. Use this setting to preaggregate \
                                            data and reduce the volumne of data retrieved',
                               values=['1min', '5min', '15min', '30min', '1H', '2H', '4H', '8H', '12H', 'day', 'week',
                                       'month', 'year']))
        inputs.append(UIMultiItem(name='sum_items', datatype=float, required=False,
                                  description='Choose items that should be added when aggregating',
                                  output_item='sum_outputs', is_output_datatype_derived=True))
        inputs.append(UIMultiItem(name='mean_items', datatype=float, required=False,
                                  description='Choose items that should be averaged when aggregating',
                                  output_item='mean_outputs', is_output_datatype_derived=True))
        inputs.append(UIMultiItem(name='min_items', datatype=float, required=False,
                                  description='Choose items that the system should find the smallest value when aggregating',
                                  output_item='mean_outputs', is_output_datatype_derived=True))
        inputs.append(UIMultiItem(name='max_items', datatype=float, required=False,
                                  description='Choose items that the system should find the largest value when aggregating',
                                  output_item='mean_outputs', is_output_datatype_derived=True))
        inputs.append(UIMultiItem(name='count_items', datatype=float, required=False,
                                  description='Choose items that the system should count the value when aggregating',
                                  output_item='mean_outputs', is_output_datatype_derived=True))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle(name='output_item', datatype=bool, description='Dummy function output'))

        return (inputs, outputs)


class IoTCosFunction(BaseTransformer):
    """
    Execute a serialized function retrieved from cloud object storage.
    Function returns a single output.

    Function is replaced by PythonFunction

    """

    is_deprecated = True

    def __init__(self, function_name, input_items, output_item=None, parameters=None):

        warnings.warn('IoTCosFunction is deprecated. Use PythonFunction.', DeprecationWarning)

        # the function name may be passed as a function object or function name (string)
        # if a string is provided, it is assumed that the function object has already been serialized to COS
        # if a function onbject is supplied, it will be serialized to cos
        self.input_items = input_items
        if output_item is None:
            self.output_item = 'output_item'
        else:
            self.output_item = output_item
        super().__init__()
        # get the cos bucket
        # if function object, serialize and get name
        self.function_name = function_name
        # The function called during execution accepts a single dictionary as input
        # add all instance variables to the parameters dict in case the function needs them
        if parameters is None:
            parameters = {}
        parameters = {**parameters, **self.__dict__}
        self.parameters = parameters

    def execute(self, df):
        db = self.get_db()
        bucket = self.get_bucket_name()
        # first test execution could include a fnction object
        # serialize it
        if callable(self.function_name):
            db.cos_save(persisted_object=self.function_name, filename=self.function_name.__name__, bucket=bucket,
                        binary=True)
            self.function_name = self.function_name.__name__
        # retrieve
        function = db.cos_load(filename=self.function_name, bucket=bucket, binary=True)
        # execute
        df = df.copy()
        rf = function(df, self.parameters)
        # rf will contain the orginal columns along with a single new output column.
        return rf

    @classmethod
    def build_ui(cls):
        # define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem('input_items'))
        inputs.append(UISingle(name='function_name', datatype=float,
                               description='Name of function object. Function object must be serialized to COS before you can use it'))
        inputs.append(UISingle(name='parameters', datatype=dict, required=False,
                               description='Parameters required by the function are provides as json.'))
        # define arguments that behave as function outputs
        outputs = []
        outputs.append(UIFunctionOutSingle('output_item'))


# All of below functions are moved from calc.py file in Analytics Service.
class Alert:

    @classmethod
    def metadata(cls):
        return _generate_metadata(cls, {
            'description': 'Create alerts that are triggered when data values reach a particular range.', 'input': [
                {'name': 'sources', 'description': 'Select one or more data items to build your alert.',
                 'type': 'DATA_ITEM', 'required': True, 'dataType': 'ARRAY',
                 'jsonSchema': {"$schema": "https://json-schema.org/draft-07/schema#", "title": "sources",
                                "type": "array", "minItems": 1, "items": {"type": "string"}}}, {'name': 'expression',
                                                                                                'description': 'Build the expression for your alert by using Python script. To reference a data item, use the format ${DATA_ITEM}.',
                                                                                                'type': 'CONSTANT',
                                                                                                'required': True,
                                                                                                'dataType': 'LITERAL'}],
            'output': [{'name': 'name', 'description': 'The name of the new alert.', 'dataType': 'BOOLEAN',
                        'tags': ['ALERT', 'EVENT']}], 'tags': ['EVENT']})

    def __init__(self, name=None, sources=None, expression=None):
        warnings.warn('Alert function is deprecated. Use AlertExpression.', DeprecationWarning)
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        if name is None or not isinstance(name, str):
            raise RuntimeError("argument name must be provided and must be a string")
        if expression is None or not isinstance(expression, str):
            raise RuntimeError("argument expression must be provided and must be a string")

        self.name = name
        self.expression = expression
        self.sources = sources

    def execute(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None

        sources_not_in_column = df.index.names
        df = df.reset_index()

        expr = re.sub(r"\$\{(\w+)\}", r"df['\1']", self.expression)
        self.logger.debug('alert_expression=%s' % str(expr))

        df[self.name] = np.where(eval(expr), True, None)

        self.logger.debug('alert_name {}'.format(self.name))
        if 'test' in self.name:
            self.logger.debug('alert_dataframe {}'.format(df[self.name]))

        df = df.set_index(keys=sources_not_in_column)

        return df


class NewColFromCalculation(BaseTransformer):

    @classmethod
    def metadata(cls):
        return _generate_metadata(cls, {'description': 'Create a new data item by expression.', 'input': [
            {'name': 'sources', 'description': 'Select one or more data items to be used in the expression.',
             'type': 'DATA_ITEM', 'required': True, 'dataType': 'ARRAY',
             'jsonSchema': {"$schema": "https://json-schema.org/draft-07/schema#", "title": "sources", "type": "array",
                            "minItems": 1, "items": {"type": "string"}}}, {'name': 'expression',
                                                                           'description': 'Build the expression by using Python script. To reference a data item, use the format ${DATA_ITEM}.',
                                                                           'type': 'CONSTANT', 'required': True,
                                                                           'dataType': 'LITERAL'}],
                                        'output': [{'name': 'name', 'description': 'The name of the new data item.'}],
                                        'tags': ['EVENT', 'JUPYTER']})

    def __init__(self, name=None, sources=None, expression=None):
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        if name is None or not isinstance(name, str):
            raise RuntimeError("argument name must be provided and must be a string")
        if expression is None or not isinstance(expression, str):
            raise RuntimeError("argument expression must be provided and must be a string")

        self.name = name
        self.expression = expression
        self.sources = sources

    def execute(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None
        sources_not_in_column = df.index.names
        df = df.reset_index()

        expr = re.sub(r"\$\{(\w+)\}", r"df['\1']", self.expression)
        self.logger.debug('new_column_expression=%s' % str(expr))

        df[self.name] = eval(expr)

        df = df.set_index(keys=sources_not_in_column)

        return df


class Filter(BaseTransformer):

    @classmethod
    def metadata(cls):
        return _generate_metadata(cls, {'description': 'Filter data by expression.', 'input': [
            {'name': 'sources', 'description': 'Select one or more data items to be used in the expression.',
             'type': 'DATA_ITEM', 'required': True, 'dataType': 'ARRAY',
             'jsonSchema': {"$schema": "https://json-schema.org/draft-07/schema#", "title": "sources", "type": "array",
                            "minItems": 1, "items": {"type": "string"}}}, {'name': 'expression',
                                                                           'description': 'Build the filtering expression by using Python script. To reference a data item, use the format ${DATA_ITEM}.',
                                                                           'type': 'CONSTANT', 'required': True,
                                                                           'dataType': 'LITERAL'},
            {'name': 'filtered_sources',
             'description': 'Data items to be kept when expression is evaluated to be true.', 'type': 'DATA_ITEM',
             'required': True, 'dataType': 'ARRAY',
             'jsonSchema': {"$schema": "https://json-schema.org/draft-07/schema#", "title": "filtered_sources",
                            "type": "array", "minItems": 1, "items": {"type": "string"}}}], 'output': [
            {'name': 'names', 'description': 'The names of the new data items.', 'dataTypeFrom': 'filtered_sources',
             'cardinalityFrom': 'filtered_sources'}], 'tags': ['EVENT', 'JUPYTER']})

    def __init__(self, names=None, filtered_sources=None, sources=None, expression=None):
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        if names is not None and isinstance(names, str):
            names = [n.strip() for n in names.split(',') if len(n.strip()) > 0]

        if names is None or not isinstance(names, list):
            raise RuntimeError("argument names must be provided and must be a list")
        if filtered_sources is None or not isinstance(filtered_sources, list) or len(filtered_sources) != len(names):
            raise RuntimeError(
                "argument filtered_sources must be provided and must be a list and of the same length of names")
        if filtered_sources is not None and not set(names).isdisjoint(set(filtered_sources)):
            raise RuntimeError("argument filtered_sources must not have overlapped items with names")
        if expression is None or not isinstance(expression, str):
            raise RuntimeError("argument expression must be provided and must be a string")

        self.names = {}
        for name, source in list(zip(names, filtered_sources)):
            self.names[source] = name
        self.expression = expression
        self.sources = sources
        self.filtered_sources = filtered_sources

    def execute(self, df):
        try:
            c = self._entity_type.get_attributes_dict()
        except Exception:
            c = None

        # Make index levels available as columns
        sources_not_in_column = df.index.names
        df = df.reset_index()

        # remove conflicting column names
        cleaned_names = {}
        for name, new_name in self.names.items():
            if name in df.columns:
                if new_name not in df.columns:
                    cleaned_names[name] = new_name
                else:
                    self.logger.warning('The filter cannot be applied to column %s because the destination column %s '
                                        'already exists in the dataframe. Available columns in the dataframe are %s' % (
                                            name, new_name, list(df.columns)))
            else:
                self.logger.warning('The filter cannot be applied to column %s because this column is not available '
                                    'in the dataframe. Therefore column %s cannot be calculated. Available columns '
                                    'in the dataframe are %s' % (name, new_name, list(df.columns)))

        # execute given expression
        expr = re.sub(r"\$\{(\w+)\}", r"df['\1']", self.expression)
        self.logger.debug('filter_expression=%s' % str(expr))
        mask = eval(expr)

        # copy columns and apply mask
        for name, new_name in self.names.items():
            df[new_name] = df[name].where(mask)

        df.set_index(keys=sources_not_in_column, drop=True, inplace=True)

        return df


class NewColFromSql(BaseTransformer):

    def _set_dms(self, dms):
        self.dms = dms

    def _get_dms(self):
        return self.dms

    @classmethod
    def metadata(cls):
        return _generate_metadata(cls, {'description': 'Create new data items by joining SQL query result.', 'input': [
            {'name': 'sql', 'description': 'The SQL query.', 'type': 'CONSTANT', 'required': True,
             'dataType': 'LITERAL'}, {'name': 'index_col',
                                      'description': 'Columns in the SQL query result to be joined (multiple items are comma separated).',
                                      'type': 'CONSTANT', 'required': True, 'dataType': 'ARRAY',
                                      'jsonSchema': {"$schema": "https://json-schema.org/draft-07/schema#",
                                                     "title": "index_col", "type": "array", "minItems": 1,
                                                     "items": {"type": "string"}}}, {'name': 'parse_dates',
                                                                                     'description': 'Columns in the SQL query result to be parsed as dates (multiple items are comma separated).',
                                                                                     'type': 'CONSTANT',
                                                                                     'required': True,
                                                                                     'dataType': 'ARRAY',
                                                                                     'jsonSchema': {
                                                                                         "$schema": "https://json-schema.org/draft-07/schema#",
                                                                                         "title": "parse_dates",
                                                                                         "type": "array", "minItems": 1,
                                                                                         "items": {"type": "string"}}},
            {'name': 'join_on', 'description': 'Data items to join the query result to.', 'type': 'DATA_ITEM',
             'required': True, 'dataType': 'ARRAY',
             'jsonSchema': {"$schema": "https://json-schema.org/draft-07/schema#", "title": "join_on", "type": "array",
                            "minItems": 1, "items": {"type": "string"}}}], 'output': [
            {'name': 'names', 'description': 'The names of the new data items.'}], 'tags': ['JUPYTER']})

    def __init__(self, names=None, sql=None, index_col=None, parse_dates=None, join_on=None):
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        if names is not None and isinstance(names, str):
            names = [n.strip() for n in names.split(',') if len(n.strip()) > 0]
        if index_col is not None and isinstance(index_col, str):
            index_col = [n.strip() for n in index_col.split(',') if len(n.strip()) > 0]
        if parse_dates is not None and isinstance(parse_dates, str):
            parse_dates = [n.strip() for n in parse_dates.split(',') if len(n.strip()) > 0]

        if names is None or not isinstance(names, list):
            raise RuntimeError("argument names must be provided and must be a list")
        if sql is None or not isinstance(sql, str) or len(sql) == 0:
            raise RuntimeError('argument sql must be given as a non-empty string')
        if index_col is None or not isinstance(index_col, list):
            raise RuntimeError('argument index_col must be provided and must be a list')
        if join_on is None:
            raise RuntimeError('argument join_on must be given')
        if parse_dates is not None and not isinstance(parse_dates, list):
            raise RuntimeError('argument parse_dates must be a list')

        self.names = names
        self.sql = sql
        self.index_col = index_col
        self.parse_dates = parse_dates
        self.join_on = asList(join_on)

    def execute(self, df):
        df_sql = self._get_dms().db.read_sql_query(self.sql, index_col=self.index_col, parse_dates=self.parse_dates)

        if len(self.names) > len(df_sql.columns):
            raise RuntimeError(
                'length of names (%d) is larger than the length of query result (%d)' % (len(self.names), len(df_sql)))

        # in case the join_on is in index, reset first then set back after join
        sources_not_in_column = df.index.names
        df = df.reset_index()
        df = df.merge(df_sql, left_on=self.join_on, right_index=True, how='left')
        df = df.set_index(keys=sources_not_in_column)

        renamed_cols = {df_sql.columns[idx]: name for idx, name in enumerate(self.names)}
        df = df.rename(columns=renamed_cols)

        return df


class NewColFromScalarSql(BaseTransformer):

    def _set_dms(self, dms):
        self.dms = dms

    def _get_dms(self):
        return self.dms

    @classmethod
    def metadata(cls):
        return _generate_metadata(cls, {
            'description': 'Create a new data item from a scalar SQL query returning a single value.', 'input': [
                {'name': 'sql', 'description': 'The SQL query.', 'type': 'CONSTANT', 'required': True,
                 'dataType': 'LITERAL'}], 'output': [{'name': 'name', 'description': 'The name of the new data item.'}],
            'tags': ['JUPYTER']})

    def __init__(self, name=None, sql=None):
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        if name is None or not isinstance(name, str):
            raise RuntimeError('argument name must be given')
        if sql is None or not isinstance(sql, str) or len(sql) == 0:
            raise RuntimeError('argument sql must be given as a non-empty string')

        self.name = name
        self.sql = sql

    def execute(self, df):
        df_sql = self._get_dms().db.read_sql_query(self.sql)
        if df_sql.shape != (1, 1):
            raise RuntimeError(
                'the scalar sql=%s does not return single value, but the shape=%s' % (len(self.sql), len(df_sql.shape)))
        df[self.name] = df_sql.iloc[0, 0]
        return df


class Shift(BaseTransformer):
    def __init__(self, name, start, end, cross_day_to_next=True):
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        self.name = name
        self.ranges = [start, end]
        self.cross_day_to_next = cross_day_to_next
        self.cross_day = (start > end)
        if self.cross_day:
            self.ranges.insert(1, dt.time(0, 0, 0))
            self.ranges.insert(1, dt.time(23, 59, 59, 999999))
        self.ranges = list(pairwise(self.ranges))

    def within(self, datetime):
        if isinstance(datetime, dt.datetime):
            date = dt.date(datetime.year, datetime.month, datetime.day)
            time = dt.time(datetime.hour, datetime.minute, datetime.second, datetime.microsecond)
        elif isinstance(datetime, dt.time):
            date = None
            time = datetime
        else:
            logger.debug('unknown datetime value type::%s' % datetime)
            raise ValueError('unknown datetime value type')

        for idx, range in enumerate(self.ranges):
            if range[0] <= time and time < range[1]:
                if self.cross_day and date is not None:
                    if self.cross_day_to_next and idx == 0:
                        date += dt.timedelta(days=1)
                    elif not self.cross_day_to_next and idx == 1:
                        date -= dt.timedelta(days=1)
                return (date, True)

        return False

    def start_time(self, shift_day=None):
        if shift_day is None:
            return self.ranges[0][0]
        else:
            if self.cross_day and self.cross_day_to_next:
                shift_day -= dt.timedelta(days=1)
            return dt.datetime.combine(shift_day, self.ranges[0][0])

    def end_time(self, shift_day=None):
        if shift_day is None:
            return self.ranges[-1][-1]
        else:
            if self.cross_day and not self.cross_day_to_next:
                shift_day += dt.timedelta(days=1)
            return dt.datetime.combine(shift_day, self.ranges[-1][-1])

    def __eq__(self, other):
        return self.name == other.name and self.ranges == other.ranges

    def __repr__(self):
        return self.__str__()

    def __str__(self):
        return "%s: (%s, %s)" % (self.name, self.ranges[0][0], self.ranges[-1][1])


class ShiftPlan(BaseTransformer):
    def __init__(self, shifts, cross_day_to_next=True):
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        shifts = {shift: [dt.time(*tuple(time)) for time in list(pairwise(time_range))] for shift, time_range in
                  shifts.items()}

        # validation: shifts cannot overlap, gaps are allowed though

        self.shifts = []
        for shift, time_range in shifts.items():
            self.shifts.append(Shift(shift, time_range[0], time_range[1], cross_day_to_next=cross_day_to_next))

        self.shifts.sort(key=lambda x: x.ranges[0][0])

        if cross_day_to_next and self.shifts[-1].cross_day:
            self.shifts.insert(0, self.shifts[-1])
            del self.shifts[-1]
        self.cross_day_to_next = cross_day_to_next

        self.logger.debug("ShiftPlan: shifts=%s, cross_day_to_next=%s" % (self.shifts, self.cross_day_to_next))

    def get_shift(self, datetime):
        for shift in self.shifts:
            ret = shift.within(datetime)
            if ret:
                return (ret[0], shift)

        return None

    def next_shift(self, shift_day, shift):
        shift_idx = None

        for idx, shft in enumerate(self.shifts):
            if shift == shft:
                shift_idx = idx
                break

        if shift_idx is None:
            logger.debug("unknown shift: %s" % str(shift))
            raise ValueError("unknown shift: %s" % str(shift))

        shift_idx = shift_idx + 1
        if shift_idx >= len(self.shifts):
            shift_idx %= len(self.shifts)
            shift_day += dt.timedelta(days=1)

        return (shift_day, self.shifts[shift_idx])

    def get_real_datetime(self, shift_day, shift, time):
        if shift.cross_day == False:
            return dt.datetime.combine(shift_day, time)

        if self.cross_day_to_next and time > shift.ranges[-1][-1]:
            # cross day shift the part before midnight
            return dt.datetime.combine(shift_day - dt.timedelta(days=1), time)
        elif self.cross_day_to_next == False and time < shift.ranges[0][0]:
            # cross day shift the part after midnight
            return dt.datetime.combine(shift_day + dt.timedelta(days=1), time)
        else:
            return dt.datetime.combine(shift_day, time)

    def split(self, start, end):
        start_shift = self.get_shift(start)
        end_shift = self.get_shift(end)

        if start_shift is None:
            raise ValueError("starting time not fit in any shift: start_shift is None")
        if end_shift is None:
            raise ValueError("ending time not fit in any shift: end_shift is None")

        if start > end:
            logger.warning('starting time must not be after ending time %s %s. Ignoring end date.' % (start, end))
            return [(start_shift, start, start)]

        if start_shift == end_shift:
            return [(start_shift, start, end)]

        splits = []
        shift_day, shift = start_shift
        splits.append((start_shift, start, self.get_real_datetime(shift_day, shift, shift.ranges[-1][-1])))
        start_shift = self.next_shift(shift_day, shift)
        while start_shift != end_shift:
            shift_day, shift = start_shift
            splits.append((start_shift, self.get_real_datetime(shift_day, shift, shift.ranges[0][0]),
                           self.get_real_datetime(shift_day, shift, shift.ranges[-1][-1])))
            start_shift = self.next_shift(shift_day, shift)
        shift_day, shift = end_shift
        splits.append((end_shift, self.get_real_datetime(shift_day, shift, shift.ranges[0][0]), end))

        return splits

    def __repr__(self):
        return self.__str__()

    def __str__(self):
        return str(self.shifts)


class IdentifyShiftFromTimestamp(BaseTransformer):

    @classmethod
    def metadata(cls):
        return _generate_metadata(cls, {
            'description': 'Identifies the shift that was active when data was received by using the timestamp on the data.',
            'input': [{'name': 'timestamp',
                       'description': 'Specify the timestamp data item on which to base your calculation.',
                       'type': 'DATA_ITEM', 'required': True, 'dataType': 'TIMESTAMP'}, {'name': 'shifts',
                                                                                         'description': 'Specify the shift plan in JSON syntax. For example, {"1": [7, 30, 16, 30]} Where 1 is the shift ID, 7 is the start hour, 30 is the start minutes, 16 is the end hour, and 30 is the end minutes. You can enter multiple shifts separated by commas.',
                                                                                         'type': 'CONSTANT',
                                                                                         'required': True,
                                                                                         'dataType': 'JSON'},
                      {'name': 'cross_day_to_next',
                       'description': 'If a shift extends past midnight, count it as the first shift of the next calendar day.',
                       'type': 'CONSTANT', 'required': False, 'dataType': 'BOOLEAN'}], 'output': [{'name': 'shift_day',
                                                                                                   'description': 'The staring timestamp of a day, as identified by the timestamp and the shift plan.',
                                                                                                   'dataType': 'TIMESTAMP',
                                                                                                   'tags': [
                                                                                                       'DIMENSION']},
                                                                                                  {'name': 'shift_id',
                                                                                                   'description': 'The shift ID, as identified by the timestamp and the shift plan.',
                                                                                                   'dataType': 'LITERAL',
                                                                                                   'tags': [
                                                                                                       'DIMENSION']}, {
                                                                                                      'name': 'shift_start',
                                                                                                      'description': 'The starting time of the shift, as identified by the timestamp and the shift plan.',
                                                                                                      'dataType': 'TIMESTAMP',
                                                                                                      'tags': [
                                                                                                          'DIMENSION']},
                                                                                                  {'name': 'shift_end',
                                                                                                   'description': 'The ending time of the shift, as identified by the timestamp and the shift plan.',
                                                                                                   'dataType': 'TIMESTAMP',
                                                                                                   'tags': [
                                                                                                       'DIMENSION']},
                                                                                                  {'name': 'hour_no',
                                                                                                   'description': 'The hour of the day, as identified by the timestamp and the shift plan.',
                                                                                                   'dataType': 'NUMBER',
                                                                                                   'tags': [
                                                                                                       'DIMENSION']}],
            'tags': ['JUPYTER']})

    def __init__(self, shift_day=None, shift_id=None, shift_start=None, shift_end=None, hour_no=None,
                 timestamp="timestamp", shifts=None, cross_day_to_next=True):
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        if shift_day is None:
            raise RuntimeError("argument shift_day must be provided: shift_day is None")
        if shift_id is None:
            raise RuntimeError("argument shift_id must be provided: shift_id is None")
        if shift_start is not None and not isinstance(shift_start, str):
            raise RuntimeError("argument shift_start must be a string")
        if shift_end is not None and not isinstance(shift_end, str):
            raise RuntimeError("argument shift_end must be a string")
        if hour_no is not None and not isinstance(hour_no, str):
            raise RuntimeError("argument hour_no must be a string")
        if timestamp is None:
            raise RuntimeError("argument timestamp must be provided: timestamp is None")
        if shifts is None or not isinstance(shifts, dict) and len(shifts) > 0:
            raise RuntimeError("argument shifts must be provided and is a non-empty dict")

        self.shift_day = shift_day
        self.shift_id = shift_id
        self.shift_start = shift_start if shift_start is not None and len(shift_start.strip()) > 0 else None
        self.shift_end = shift_end if shift_end is not None and len(shift_end.strip()) > 0 else None
        self.hour_no = hour_no if hour_no is not None and len(hour_no.strip()) > 0 else None
        self.timestamp = timestamp

        self.shifts = ShiftPlan(shifts, cross_day_to_next=cross_day_to_next)

    def execute(self, df):
        generated_values = {self.shift_day: [], self.shift_id: [], 'self.shift_start': [], 'self.shift_end': [],
                            'self.hour_no': [], }
        df[self.shift_day] = self.shift_day
        df[self.shift_id] = self.shift_id
        if self.shift_start is not None:
            df[self.shift_start] = self.shift_start
        if self.shift_end is not None:
            df[self.shift_end] = self.shift_end
        if self.hour_no is not None:
            df[self.hour_no] = self.hour_no

        timestampIndex = df.index.names.index(self.timestamp) if self.timestamp in df.index.names else None
        if timestampIndex is not None:
            # Timestamp is a index level
            for idx in df.index:
                t = idx[timestampIndex]
                if isinstance(t, str):
                    t = pd.to_datetime(t)

                ret = self.shifts.get_shift(t)
                if ret is None:
                    continue

                shift_day, shift = ret

                generated_values[self.shift_day].append(
                    pd.Timestamp(year=shift_day.year, month=shift_day.month, day=shift_day.day))
                generated_values[self.shift_id].append(shift.name)
                generated_values['self.shift_start'].append(shift.start_time(shift_day))
                generated_values['self.shift_end'].append(shift.end_time(shift_day))
                generated_values['self.hour_no'].append(t.hour)
        else:
            # Timestamp is a column
            for idx, value in df[self.timestamp].items():
                t = value
                if isinstance(t, str):
                    t = pd.to_datetime(t)

                ret = self.shifts.get_shift(t)
                if ret is None:
                    continue

                shift_day, shift = ret

                generated_values[self.shift_day].append(
                    pd.Timestamp(year=shift_day.year, month=shift_day.month, day=shift_day.day))
                generated_values[self.shift_id].append(shift.name)
                generated_values['self.shift_start'].append(shift.start_time(shift_day))
                generated_values['self.shift_end'].append(shift.end_time(shift_day))
                generated_values['self.hour_no'].append(t.hour)

        df[self.shift_day] = generated_values[self.shift_day]
        df[self.shift_id] = generated_values[self.shift_id]
        if self.shift_start is not None:
            df[self.shift_start] = generated_values['self.shift_start']
        if self.shift_end is not None:
            df[self.shift_end] = generated_values['self.shift_end']
        if self.hour_no is not None:
            df[self.hour_no] = generated_values['self.hour_no']

        return df


class SplitDataByActiveShifts(BaseTransformer):

    @classmethod
    def metadata(cls):
        return _generate_metadata(cls, {
            'description': 'Identifies the shift that was active when data was received by using the timestamp on the data.',
            'input': [{'name': 'start_timestamp',
                       'description': 'Specify the timestamp data item on which the data to be split must be based.',
                       'type': 'DATA_ITEM', 'required': True, 'dataType': 'TIMESTAMP'}, {'name': 'end_timestamp',
                                                                                         'description': 'Specify the timestamp data item on which the data to be split must be based.',
                                                                                         'type': 'DATA_ITEM',
                                                                                         'required': True,
                                                                                         'dataType': 'TIMESTAMP'},
                      {'name': 'shifts',
                       'description': 'Specify the shift plan in JSON syntax. For example, {"1": [7, 30, 16, 30]} Where 1 is the shift ID, 7 is the start hour, 30 is the start minutes, 16 is the end hour, and 30 is the end minutes. You can enter multiple shifts separated by commas.',
                       'type': 'CONSTANT', 'required': True, 'dataType': 'JSON'}, {'name': 'cross_day_to_next',
                                                                                   'description': 'If a shift extends past midnight, count it as the first shift of the next calendar day.',
                                                                                   'type': 'CONSTANT',
                                                                                   'required': False,
                                                                                   'dataType': 'BOOLEAN'}], 'output': [
                {'name': 'shift_day',
                 'description': 'The staring timestamp of a day, as identified by the timestamp and the shift plan.',
                 'dataType': 'TIMESTAMP', 'tags': ['DIMENSION']},
                {'name': 'shift_id', 'description': 'The shift ID, as identified by the timestamp and the shift plan.',
                 'dataType': 'LITERAL', 'tags': ['DIMENSION']}, {'name': 'shift_start',
                                                                 'description': 'The starting time of the shift, as identified by the timestamp and the shift plan.',
                                                                 'dataType': 'TIMESTAMP', 'tags': ['DIMENSION']},
                {'name': 'shift_end',
                 'description': 'The ending time of the shift, as identified by the timestamp and the shift plan.',
                 'dataType': 'TIMESTAMP', 'tags': ['DIMENSION']}], 'tags': ['JUPYTER']})

    def __init__(self, start_timestamp, end_timestamp, ids='id', shift_day=None, shift_id=None, shift_start=None,
                 shift_end=None, shifts=None, cross_day_to_next=True):
        self.logger = logging.getLogger('%s.%s' % (self.__module__, self.__class__.__name__))

        if ids is None:
            raise RuntimeError("argument ids must be provided")
        if start_timestamp is None:
            raise RuntimeError("argument start_timestamp must be provided")
        if end_timestamp is None:
            raise RuntimeError("argument end_timestamp must be provided")
        if shift_day is None:
            raise RuntimeError("argument shift_day must be provided")
        if shift_id is None:
            raise RuntimeError("argument shift_id must be provided")
        if shift_start is not None and not isinstance(shift_start, str):
            raise RuntimeError("argument shift_start must be a string")
        if shift_end is not None and not isinstance(shift_end, str):
            raise RuntimeError("argument shift_end must be a string")
        if shifts is None or not isinstance(shifts, dict) and len(shifts) > 0:
            raise RuntimeError("argument shifts must be provided and is a non-empty dict")

        self.ids = ids
        self.start_timestamp = start_timestamp
        self.end_timestamp = end_timestamp

        self.shift_day = shift_day
        self.shift_id = shift_id
        self.shift_start = shift_start if shift_start is not None and len(shift_start.strip()) > 0 else None
        self.shift_end = shift_end if shift_end is not None and len(shift_end.strip()) > 0 else None

        self.shifts = ShiftPlan(shifts, cross_day_to_next=cross_day_to_next)

    def execute(self, df):
        generated_rows = []
        generated_values = {self.shift_day: [], self.shift_id: [], 'self.shift_start': [], 'self.shift_end': [], }
        append_generated_values = {self.shift_day: [], self.shift_id: [], 'self.shift_start': [],
                                   'self.shift_end': [], }
        df[self.shift_day] = self.shift_day
        df[self.shift_id] = self.shift_id
        if self.shift_start is not None:
            df[self.shift_start] = self.shift_start
        if self.shift_end is not None:
            df[self.shift_end] = self.shift_end

        # self.logger.debug('df_index_before_move=%s' % str(df.index.to_frame().dtypes.to_dict()))
        indexes_moved_to_columns = df.index.names
        df = df.reset_index()
        # self.logger.debug('df_index_after_move=%s, df_columns=%s' % (str(df.index.to_frame().dtypes.to_dict()), str(df.dtypes.to_dict())))

        # Remember positions of columns in dataframe (position starts with 1 because df_row will contain index of
        # dataframe at position 0)
        position_column = {}
        for pos, col_name in enumerate(df.columns, 1):
            position_column[col_name] = pos

        cnt = 0
        cnt2 = 0
        for df_row in df.itertuples(index=True, name=None):
            idx = df_row[0]
            if cnt % 1000 == 0:
                self.logger.debug('%d rows processed, %d rows added' % (cnt, cnt2))

            cnt += 1
            row_start_timestamp = df_row[position_column[self.start_timestamp]]
            row_end_timestamp = df_row[position_column[self.end_timestamp]]
            if pd.notna(row_start_timestamp) and pd.notna(row_end_timestamp):
                result_rows = self.shifts.split(pd.to_datetime(row_start_timestamp), pd.to_datetime(row_end_timestamp))
            elif pd.notna(row_start_timestamp):
                shift_day, shift = self.shifts.get_shift(pd.to_datetime(row_start_timestamp))
                generated_values[self.shift_day].append(pd.to_datetime(shift_day.strftime('%Y-%m-%d')))
                generated_values[self.shift_id].append(shift.name)
                generated_values['self.shift_start'].append(shift.start_time(shift_day))
                generated_values['self.shift_end'].append(shift.end_time(shift_day))
                continue
            else:
                generated_values[self.shift_day].append(None)
                generated_values[self.shift_id].append(None)
                generated_values['self.shift_start'].append(None)
                generated_values['self.shift_end'].append(None)
                continue
            # self.logger.debug(result_rows)

            for i, result_row in enumerate(result_rows):
                shift_day, shift = result_row[0]
                start_timestamp = result_row[1]
                end_timestamp = result_row[2]

                if i == 0:
                    # accessing original row must not be through the itterrows's row since that's a copy
                    # but accessing by loc slicing is really slow, so we only do it when needed, and it is
                    # assumed cross-shift is relatively rare
                    if len(result_rows) > 1:
                        df.loc[idx, self.start_timestamp] = start_timestamp
                        df.loc[idx, self.end_timestamp] = end_timestamp

                    generated_values[self.shift_day].append(pd.to_datetime(shift_day.strftime('%Y-%m-%d')))
                    generated_values[self.shift_id].append(shift.name)
                    generated_values['self.shift_start'].append(shift.start_time(shift_day))
                    generated_values['self.shift_end'].append(shift.end_time(shift_day))
                else:
                    cnt2 += 1
                    new_row = pd.Series(df_row[1:], index=df.columns)
                    new_row[self.start_timestamp] = start_timestamp
                    new_row[self.end_timestamp] = end_timestamp
                    generated_rows.append(new_row)

                    append_generated_values[self.shift_day].append(pd.to_datetime(shift_day.strftime('%Y-%m-%d')))
                    append_generated_values[self.shift_id].append(shift.name)
                    append_generated_values['self.shift_start'].append(shift.start_time(shift_day))
                    append_generated_values['self.shift_end'].append(shift.end_time(shift_day))

        self.logger.debug('original_rows=%d, rows_added=%d' % (cnt, cnt2))
        if len(generated_rows) > 0:
            # self.logger.debug('df_shape=%s' % str(df.shape))
            df = df.append(generated_rows, ignore_index=True)
            self.logger.debug('df_shape=%s' % str(df.shape))

            generated_values[self.shift_day].extend(append_generated_values[self.shift_day])
            generated_values[self.shift_id].extend(append_generated_values[self.shift_id])
            generated_values['self.shift_start'].extend(append_generated_values['self.shift_start'])
            generated_values['self.shift_end'].extend(append_generated_values['self.shift_end'])

        self.logger.debug('length_generated_values=%s, length_generated_rows=%s' % (
            len(generated_values[self.shift_day]), len(generated_rows)))

        df[self.shift_day] = generated_values[self.shift_day]
        df[self.shift_id] = generated_values[self.shift_id]
        if self.shift_start is not None:
            df[self.shift_start] = generated_values['self.shift_start']
        if self.shift_end is not None:
            df[self.shift_end] = generated_values['self.shift_end']

        df = df.set_index(keys=indexes_moved_to_columns, drop=True, append=False)

        return df


class InvokeWMLModel(DataExpanderTransformer):
    '''
    Pass multivariate data in input_items to a regression function deployed to
    Watson Machine Learning. The results are passed back to the univariate
    output_items column.
    Credentials for the WML endpoint representing the deployed function are stored
    as pipeline constants, a name to lookup the WML credentials as JSON document.
    Example: 'my_deployed_endpoint_wml_credentials' referring to
    {
	    "apikey": "<my api key",
	    "url": "https://us-south.ml.cloud.ibm.com",
	    "space_id": "<my space id>",
	    "deployment_id": "<my deployment id">
    }
    This name is passed to InvokeWMLModel in wml_auth.
    '''
    def __init__(self, input_items, wml_auth, output_items):
        super().__init__(input_items)

        logger.debug(input_items)

        self.whoami = 'InvokeWMLModel'

        self.input_items = input_items

        if isinstance(output_items, str):
            self.output_items = [output_items]    # regression
        else:
            self.output_items = output_items      # classification

        self.wml_auth = wml_auth

        self.deployment_id = None
        self.apikey = None
        self.wml_endpoint = None
        self.space_id = None

        self.client = None

        self.logged_on = False
        self.init_local_model = False
        self.has_access_to_db = True

    def __str__(self):
        out = self.__class__.__name__
        try:
            out = out + 'Input: ' + str(self.input_items) + '\n'
            out = out + 'Output: ' + str(self.output_items) + '\n'

            if self.wml_auth is not None:
                out = out + 'WML auth: ' + str(self.wml_auth) + '\n'
            else:
                #out = out + 'APIKey: ' + str(self.apikey) + '\n'
                out = out + 'WML endpoint: ' + str(self.wml_endpoint) + '\n'
                out = out + 'WML space id: ' + str(self.space_id) + '\n'
                out = out + 'WML deployment id: ' + str(self.deployment_id) + '\n'
        except Exception:
            pass
        return out

    # initialize local model is a NoOp for superclass
    def initialize_local_model(self):
        return False

    # inference on local model is a NoOp for superclass
    def call_local_model(self, df):
       return df

    def login(self):

        # only do it once
        if self.logged_on:
            return

        self.logged_on = self.initialize_local_model()
        if self.logged_on:
            logger.info('using local model')
            return

        # retrieve WML credentials as constant
        #    {"apikey": api_key, "url": 'https://' + location + '.ml.cloud.ibm.com'}
        c = None
        if isinstance(self.wml_auth, str):
            try:
                wml_auth = ast.literal_eval(self.wml_auth) # no full eval due to security
                self.wml_auth = wml_auth
            except Exception as le:
                logger.info("Converting WatsonX credentials to a dict failed")
                pass

        if isinstance(self.wml_auth, dict):
            wml_credentials = self.wml_auth
        elif self.wml_auth is not None:
            # check if exists, but empty
            if not self.wml_auth:
                self.logged_on = self.initialize_local_model()
            try:
                c = self._entity_type.get_attributes_dict()
            except Exception:
                c = None
            try:
                wml_credentials = c[self.wml_auth]
            except Exception as ae:
                raise RuntimeError("No WML credentials specified")
        else:
            wml_credentials = {'apikey': self.apikey , 'url': self.wml_endpoint, 'space_id': self.space_id}

        try:
            self.deployment_id = wml_credentials['deployment_id']
            self.space_id = wml_credentials['space_id']
            logger.info('Found credentials for WML')
        except Exception as ae:
            raise RuntimeError("No valid WML credentials specified")

        # get client and check credentials
        url = None
        api_key = None
        space = None
        project = None
        deployment_id = None
        for key in wml_credentials.keys():
            if key == 'url': url = wml_credentials[key]
            if key == 'token' or key == 'apikey': api_key = wml_credentials[key]
            if key == 'space_id': space_id = wml_credentials[key]
            if key == 'project_id': project_id = wml_credentials[key]  # for later usage
            if key == 'deployment_id': deployment_id = wml_credentials[key]
        
        credentials = Credentials(url=url, api_key=api_key)
        print(url, api_key, space_id, project, deployment_id)

        #self.client = APIClient(wml_credentials)
        self.client = APIClient(credentials, space_id=space_id)
        #self.client.set.default_space(wml_credentials['space_id'])
        self.client.set.default_space(space_id)
        '''
        self.client = APIClient(credentials, space=space)

        if self.client is None:
            #logger.error('WML API Key invalid')
            raise RuntimeError("WML API Key invalid")

        # set space
        #self.client.set.default_space(wml_credentials['space_id'])
        '''

        # check deployment
        deployment_details = self.client.deployments.get_details(self.deployment_id, 1)
        # ToDo - test return and error msg
        logger.debug('Deployment Details check results in ' + str(deployment_details))

        self.logged_on = True

    # subclasses are supposed to implement a condition here
    def check_size(self, size_df):
        return False

    def execute(self, df):

        logger.info('InvokeWML exec' + str(df.describe()))
        logger.debug("InvokeWML exec columns " + str(df.columns) + ", index " + str(df.index.names))

        sizebyentity = df.groupby(level=[0]).size()

        df_new = None

        self.window_too_small = self.check_size(sizebyentity)

        # Create missing columns before doing group-apply
        df_copy = df.copy()
        missing_cols = [x for x in (self.output_items) if x not in df_copy.columns]
        for m in missing_cols:
            df_copy[m] = None

        if not hasattr(self, 'dms'): 
            # indicate that we must not attempt to load more data
            self.has_access_to_db = False
            logger.warning('Started without database access')

        # we don't have enough data, haven't loaded data yet and ..
        # we have access to our database and are allowed to go to it
        if self.window_too_small and self.original_frame is None and self.has_access_to_db and self.allowed_to_expand:
            logger.info('Expand dataset')
            self.login()

            # only expand if there is some new data but just not enough, otherwise df_new is left None
            if not sizebyentity.empty:
                # TODO compute the lookback parameter based on window size and overlap
                df_new = self.expand_dataset(df_copy, (np.unique(df_copy.index.get_level_values(0).values).shape[0] + 1) * (self.context + self.horizon))

            # drop NaN for input items and create output items
            if df_new is not None:
                df_new[self.input_items] = df_new[self.input_items].fillna(0)
                missing_cols = [x for x in (self.output_items) if x not in df_new.columns]
                for m in missing_cols:
                    df_new[m] = None

                # drive by-entity scoring with the expanded dataset - TODO check size again
                df_new = super().execute(df_new)
                #group_base = [pd.Grouper(axis=0, level=0)]
                #df_new = df_new.groupby(group_base).apply(self._calc)

        # do not execute if we do not have enough data
        elif self.window_too_small:
            logger.warning('Not enough data to score')
            return df_copy

        self.login()

        if df_new is None:
            df_new = super().execute(df_copy)
        else:
            df_new = self.original_frame

        logger.debug("InvokeWML results: " + str(df_new.describe()))
        logger.debug("InvokeWML columns " + str(df_new.columns) + ", index " + str(df_new.index.names))

        return df_new


    def _calc(self, df):

        entity = None
        try:
            entity = df.index[0][0]
        except Exception as e:
            logger.warning('empty sub frame in InvokeWML: ' + str(e))
            return df

        # get rid of entity id as part of the index
        #df = df.droplevel(0)

        # if we could not log on *and* support a local replacement model
        #  do inference with the local model
        if self.init_local_model:
            logging.info("Calling local model for entity " + entity)
            df = self.call_local_model(df)
            df = self.merge_expanded_frame_by_entity(df.droplevel(0), entity)
            return df

        if len(self.input_items) >= 1:
            rows = df[self.input_items].fillna(0).values

            logger.debug("Payload shape: " + str(rows.shape))

            if rows.shape[0] > 0 and not np.issubdtype(rows.dtype, np.number):
                try:
                    rows = rows.astype(np.float64)
                except Exception as numerr:
                    logger.warn("Non numeric input to InvokeWML " + str(rows.dtype))
                    logger.info("Payload example: " + str(rows[0:5]))
                    pass

            if rows.shape[0] > 0:
                Rows = rows.tolist()
                scoring_payload = {
                    'input_data': [{
                        'fields': self.input_items,
                        'values': Rows}]
                }
            else:
                logging.info("Empty data frame, WML Model is not invoked.")
                return df
        else:
            logging.error("no input columns provided, forwarding all")
            return df

        results = self.client.deployments.score(self.deployment_id, scoring_payload)

        if results:
            # Regression
            if len(self.output_items) == 1:
                df.loc[:, self.output_items] = \
                    np.array(results['predictions'][0]['values']).flatten()
            # Classification
            else:
                arr = np.array(results['predictions'][0]['values'])
                df.loc[:, self.output_items[0]] = arr[:,0].astype(int)
                arr2 = np.array(arr[:,1].tolist())
                df.loc[:, self.output_items[1]] = arr2.T[0]

        else:
            logging.error('error invoking external model')

        return df


    @classmethod
    def build_ui(cls):
        #define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem(name = 'input_items', datatype=float,
                                  description = "Data items adjust", is_output_datatype_derived = True))
        inputs.append(UISingle(name='wml_auth', datatype=str,
                               description='Endpoint to WML service where model is hosted', tags=['TEXT'], required=True))

        # define arguments that behave as function outputs
        outputs=[]
        return (inputs, outputs)


class InvokeWMLClassifier(InvokeWMLModel):
    '''
    Pass multivariate data in input_items to a classification function deployed to
    Watson Machine Learning. The results are passed back to the univariate
    output_items column.
    Credentials for the WML endpoint representing the deployed function are stored
    as pipeline constants, a name to lookup the WML credentials as JSON document.
    Example: 'my_deployed_endpoint_wml_credentials' referring to
    {
	    "apikey": "<my api key",
	    "url": "https://us-south.ml.cloud.ibm.com",
	    "space_id": "<my space id>",
	    "deployment_id": "<my deployment id">
    }
    This name is passed to InvokeWMLModel in wml_auth.
    '''
    def __init__(self, input_items, wml_auth, output_items, confidence):
        super().__init__(input_items, wml_auth, [output_items, confidence])

        self.whoami = 'InvokeWMLClassifier'


    @classmethod
    def build_ui(cls):
        #define arguments that behave as function inputs
        inputs = []
        inputs.append(UIMultiItem(name = 'input_items', datatype=float,
                                  description = "Data items adjust", is_output_datatype_derived = True))
        inputs.append(UISingle(name='wml_auth', datatype=str,
                               description='Endpoint to WML service where model is hosted', tags=['TEXT'], required=True))

        # define arguments that behave as function outputs
        outputs=[]
        outputs.append(UISingle(name='output_items', datatype=float))
        outputs.append(UISingle(name='confidence', datatype=float))
        return (inputs, outputs)


class MsiOccupancyCountByUnit(BaseTransformer):

    def __init__(self, occupancy_count, weights, weighted_occupancy_counts):
        super().__init__()
        self.occupancy_count = occupancy_count
        self.weights = weights
        self.weighted_occupancy_counts = weighted_occupancy_counts

    def execute(self, df):
        # Determine contribution of each unit
        total_weight = 0
        for unit in self.weights:
            total_weight = total_weight + np.where(df[unit] == True, 1, 0)

        # Determine occupancy count per contributing unit
        # Hint: Division by zero returns np.inf
        s_unit_occupancy_count = df[self.occupancy_count].astype(float) / total_weight

        # Determine occupancy count for each unit
        for unit, weighted_count in zip(self.weights, self.weighted_occupancy_counts):
            # Fill in values for those units only which contribute to the total weight
            # As a consequence, we never fill in any zeros
            df[weighted_count] = s_unit_occupancy_count.where(df[unit], np.nan)

        return df


class MsiOccupancyRate(BaseTransformer):
    def __init__(self, occupancy_count, capacity, occupancy_rate):
        super().__init__()
        self.output = occupancy_rate
        self.input = occupancy_count
        self.capacity = capacity

    def execute(self, df):
        df[self.output] = df[self.input].astype(float).div(df[self.capacity].astype(float), axis=0)*100.0
        df[self.output] = df[self.output].round(2)

        return df


class MsiFrequencyRate(BaseTransformer):

    KPI_FUNCTION_NAME = "OccupancyFrequencyRate"

    def __init__(self, occupancy_per_day, office_hour_start=None, office_hour_end=None, frequency_rate=None):
        super().__init__()

        if occupancy_per_day is not None and len(occupancy_per_day) > 0:
            self.input_name = occupancy_per_day
        else:
            raise RuntimeError(f"Function {self.KPI_FUNCTION_NAME} requires the parameter occupancy_per_day "
                               f"but parameter occupancy_per_day is empty: occupancy_per_day={occupancy_per_day}")

        self.office_hour_start = office_hour_start
        self.office_hour_end = office_hour_end

        # Hint: office_hour_start == office_hour_end == None is a valid scenario; we assume 00:00 and 24:00 when None.
        if self.office_hour_start is not None and self.office_hour_start == self.office_hour_end:
            raise RuntimeError(f"The dimension used as office_hour_start is identical to the dimension used as "
                               f"office_hour_end: {self.office_hour_start}")

        if frequency_rate is not None and len(frequency_rate) > 0:
            self.output_name = frequency_rate
        else:
            raise RuntimeError(f"No name was provided for the metric which is calculated by function "
                               f"{self.KPI_FUNCTION_NAME}: frequency_rate={frequency_rate}")

    def execute(self, df):

        # Determine availability per space
        if self.office_hour_start is not None and self.office_hour_end is not None:
            df_per_space = df[[self.office_hour_start, self.office_hour_end]].groupby(df.index.names[0]).first()
            s_availability = pd.to_timedelta(df_per_space[self.office_hour_end].where(df_per_space[self.office_hour_end].notna(), "24:00") + ":00") - \
                             pd.to_timedelta(df_per_space[self.office_hour_start].where(df_per_space[self.office_hour_start].notna(), "00:00") + ":00")

        elif self.office_hour_start is not None and self.office_hour_end is None:
            s_start_per_space = df[self.office_hour_start].groupby(df.index.names[0]).first()
            s_availability = pd.to_timedelta("24:00:00") - \
                             pd.to_timedelta(s_start_per_space.where(s_start_per_space.notna(), "00:00") + ":00")

        elif self.office_hour_start is None and self.office_hour_end is not None:
            s_end_per_space = df[self.office_hour_end].groupby(df.index.names[0]).first()
            s_availability = pd.to_timedelta(s_end_per_space.where(s_end_per_space.notna(), "24:00") + ":00")

        else:
            s_availability = None

        # Get a new data frame with column self.input_name. Either merge s_availability with new data frame or set new
        # column to 24 hours when s_availability is not available
        df_occupancy = df[[self.input_name]].copy()
        availability_name = self.input_name + UNIQUE_EXTENSION_LABEL
        if s_availability is not None:
            # Convert pd.Timedelta to hours (float64)
            s_availability = s_availability.dt.total_seconds() / 3600
            s_availability.name = availability_name
            df_occupancy = df_occupancy.join(s_availability, how='left', on=df_occupancy.index.names[0])
        else:
            df_occupancy[availability_name] = 24.0

        # Divide frequency by availability. Avoid division by zero, replace frequency by -1 for negative availabilities
        # to indicate implausible configuration
        s_avail_greater_zero = (df_occupancy[availability_name] > 0.0)
        df_occupancy[self.input_name].where(s_avail_greater_zero, -1, inplace=True)
        df_occupancy[availability_name].where(s_avail_greater_zero, 100, inplace=True)

        df[self.output_name] = (df_occupancy[self.input_name] / df_occupancy[availability_name]) * 100

        return df

class Mist(BaseFunction):
    """
    Pass-through aggregator for Mist presence metrics.

    Mist data is inserted directly into the output table by backend team.
    This function skips all computation and reads the pre-existing values from
    the DB so that downstream KPIs can consume them.
    """
    is_direct_aggregator = True


    def __init__(self, name=None, **kwargs):
        super().__init__()
        self.output_name = name

    def _has_dependents(self):
        """
        Return True when at least one other KPI in the entity type declares
        ``self.output_name`` as one of its inputs.

        Uses ``dms.data_items`` as the source of truth.  Each entry's
        ``kpiFunctionDto['input']`` dict holds the argument values exactly as
        configured on the server — the same values that are unpacked as kwargs
        when the function object is instantiated (metadata.py:2307).  This is
        always populated at execute() time regardless of pipeline build order,
        unlike ``_input_set`` which is only resolved later during registration.
        """
        try:
            data_items = self.dms.data_items.data_items
        except AttributeError:
            # dms not available — assume we are needed.
            return True

        for item_name, item_meta in data_items.items():
            if item_name == self.output_name:
                # This entry describes Mist's own output — skip it.
                continue
            kpi_dto = item_meta.get('kpiFunctionDto') if item_meta else None
            if kpi_dto is None:
                continue
            for v in kpi_dto.get('input', {}).values():
                if isinstance(v, list):
                    if self.output_name in v:
                        return True
                elif v == self.output_name:
                    return True

        return False

    def execute(self, df, group_base, group_base_names, start_ts=None, end_ts=None, entities=None, offset=None):

        # Skip the DB read entirely when no other KPI consumes this output.
        if not self._has_dependents():
            logger.debug('Mist: skipping DB read for %s — no dependents found', self.output_name)
            empty = pd.Series(
                [],
                index=pd.MultiIndex.from_arrays([[], pd.DatetimeIndex([])], names=group_base_names),
                name=self.output_name,
                dtype='float64',
            )
            return empty.to_frame()

        result_data_item = self.dms.entity_type_obj._data_items.get(self.output_name)
        sql_output_table_name = result_data_item.get('sourceTableName')

        agg_frequency = find_frequency_from_data_item(result_data_item, self.dms.granularities)

        aligned_run_end = rollback_to_interval_boundary(self.dms.launch_date, agg_frequency)
        if self.dms.previous_launch_date is not None:
            aligned_run_start = rollback_to_interval_boundary(self.dms.previous_launch_date, agg_frequency)
        else:
            time_min = df.index.get_level_values(level=group_base_names[1]).min() if not df.empty else pd.NaT
            if pd.notna(time_min):
                aligned_run_start = rollback_to_interval_boundary(time_min, agg_frequency)
            else:
                aligned_run_start = aligned_run_end

        if self.dms.running_with_backtrack:
            aligned_cycle_start = rollback_to_interval_boundary(start_ts + offset, agg_frequency) - offset
            aligned_cycle_end = rollback_to_interval_boundary(end_ts + offset, agg_frequency) - offset
        else:
            aligned_cycle_start = aligned_run_start
            aligned_cycle_end = aligned_run_end

        logger.debug(
            'Mist: output_name=%s, aligned_cycle_start=%s, aligned_cycle_end=%s',
            self.output_name, aligned_cycle_start, aligned_cycle_end)

        data_type = result_data_item.get('columnType', 'NUMBER')

        s_result = None
        if aligned_cycle_start < aligned_cycle_end:
            loaded_df = get_calc_metric_data(
                dms=self.dms,
                data_item_name=self.output_name,
                data_type=data_type,
                column_key=self.output_name,
                schema_name=self.dms.schema,
                table_name=sql_output_table_name,
                start_ts=aligned_cycle_start,
                end_ts=aligned_cycle_end,
                entities=entities,
            )

            if not loaded_df.empty:
                loaded_df = loaded_df.set_index(group_base_names)
                s_result = loaded_df[self.output_name].rename(self.output_name)
                logger.debug('Mist: loaded %d rows from DB for %s', len(s_result), self.output_name)

        if s_result is None:
            s_result = pd.Series(
                [],
                index=pd.MultiIndex.from_arrays([[], pd.DatetimeIndex([])], names=group_base_names),
                name=self.output_name,
                dtype='float64',
            )

        # Mark this output as transient in dms.data_items so PersistColumns skips it.
        # Mist data is inserted externally — the pipeline must never overwrite it.
        item_meta = self.dms.data_items.get(self.output_name)
        if item_meta is not None:
            item_meta['transient'] = True

        return s_result.to_frame()


def pairwise(iterable):
    "s -> (s0, s1), (s2, s3), (s4, s5), ..."
    a = iter(iterable)
    return zip(a, a)
