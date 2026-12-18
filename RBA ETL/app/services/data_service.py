import numpy as np
import pandas as pd
import datetime, json
import pymysql
import os
import traceback

from datetime import timedelta, datetime
from typing import List, Tuple
from functools import lru_cache

from flask import g as global_thread_local
from flask import current_app as app

from sqlalchemy import and_, func
from sqlalchemy import create_engine

from ..entities.models import PreparedSand, SMCData, Customer, ConsumptionBooking, FoundryLine, ScadaData
from ..errors.exceptions import SandmanError


from etl import get_last_processed_timestamp

def get_smc_data(line_id, from_date, to_date):
    app.logger.info(f'date range: {from_date} - {to_date}')
    cond = and_(SMCData.foundry_line_id == line_id, SMCData.date >= from_date,
                SMCData.date <= to_date)
    qry = global_thread_local.SESSION.query(SMCData).filter(cond)
    smc_data = qry.all()
    app.logger.info("total smc row: %d", len(smc_data))
    if smc_data is None or len(smc_data) == 0:
        raise SandmanError("SMC data not found for foundry line {line_id} from {from_date} to {to_date}",
                           {"line_id": line_id, "from_date": from_date, "to_date": to_date})

    smc_df = pd.DataFrame([obj.__dict__ for obj in smc_data])
    smc_df.drop(['_sa_instance_state'], axis=1, inplace=True)

    return smc_df


def get_shift_cutoff(config):
    """Start time of shift A (07:00). B-shift clock times before this belong to the NEXT calendar day."""
    return datetime.strptime(config["shift_time"]["A"][0], "%H:%M:%S").time()


def to_real_datetime(day, clock_time, shift, cutoff):
    """
    Real calendar datetime of a foundry-dated record.
    The foundry date (and the booking date) is the date the B shift STARTED, so a B-shift time
    before 07:00 (00:00-07:00) happened on the next calendar day.
    """
    real = datetime.combine(day, clock_time)
    if shift == 'B' and clock_time < cutoff:
        real += timedelta(days=1)
    return real


def smc_data_processing_rba(smc_df, config):
    """
    Adds 'datetime' (foundry-date based, used to merge with the additive data), 'actual_datetime'
    (real calendar time) and 'batch_counter'. Returns the dataframe sorted in real time.
    """
    cutoff = get_shift_cutoff(config)
    smc_df['datetime'] = smc_df.apply(
        lambda row: datetime.combine(row['date'], row['time']),
        axis=1
    )
    smc_df['actual_datetime'] = smc_df.apply(
        lambda row: to_real_datetime(row['date'], row['time'], row['shift'], cutoff),
        axis=1
    )
    # The counter must follow real time. Counting in database order (or in foundry-date order, where the
    # 00:00-07:00 rows of a B shift come before the 19:00-24:00 rows) restarts the count at midnight.
    smc_df = smc_df.sort_values('actual_datetime', kind='mergesort').reset_index(drop=True)
    smc_df['batch_counter'] = smc_df.groupby(config['Batch_reset']).cumcount() + 1
    smc_df['datetime'] = pd.to_datetime(smc_df['datetime'], format='%Y-%m-%d %H:%M')
    smc_df['actual_datetime'] = pd.to_datetime(smc_df['actual_datetime'])
    print(smc_df['datetime'].isnull().sum())
    print(smc_df.head(5))
    return smc_df


def read_customer(customer_id):
    customer = global_thread_local.SESSION.query(Customer).get(customer_id)
    return customer


def get_foundry_line(line_id):
    qry = global_thread_local.SESSION.query(FoundryLine).filter(FoundryLine.pkey == line_id)
    foundry_line = qry.one()
    # print(dir(foundry_line))
    return foundry_line


def get_scada_db_props(line, line_id):
    """Read the plant (SCADA) database settings of a foundry line. Never log these, they hold a password."""
    if not line.scada_db_properties_json:
        raise SandmanError("No SCADA database settings (scada_db_properties_json) for foundry line {line_id}",
                           {"line_id": line_id})
    return json.loads(line.scada_db_properties_json)


def get_consumption_bookings(line_id, from_date, to_date):
    cond = and_(ConsumptionBooking.foundry_line_id == line_id, ConsumptionBooking.date >= from_date,
                ConsumptionBooking.date <= to_date)

    qry = global_thread_local.SESSION \
        .query(ConsumptionBooking).filter(cond)

    cons_booking_db_data = qry.all()
    app.logger.info("total consumption bookings: %d", len(cons_booking_db_data))

    cons_booking_df = pd.DataFrame([obj.__dict__ for obj in cons_booking_db_data])
    cons_booking_df.drop(['_sa_instance_state', 'version', 'created_by', 'created_on', 'pkey', 'deleted',
                  'last_updated_by', 'last_updated_on', 'temp_line', 'next_running_component', 'foundry_line_group_id',
                  'foundry_mixer_id', 'foundry_line_id'], axis=1, inplace=True)

    print(cons_booking_df.dtypes)
    print(cons_booking_df.head(5))

    column_mapping = {
        "date": "Date",
        "shift": "Shift",
        "component_id": "ComponentId",
        "start_time": "StartTime",
        "end_time": "EndTime",
        "total_mould": "Total Mould Made",
        "unpoured_mould": "Unpoured Mould",
        "newsand_sp": "New Sand Set Point",
        "bentonite_sp": "Bentonite Set Point",
        "coaldust_sp": "Coal Dust Set Point",
        "water_sp": "Water Set Point",
        "no_of_boxes_poured": "No of Boxes Poured",
        "bad_batches": "Bad Batches",
        "no_of_batches": "No of Batches"
    }

    cons_booking_df = cons_booking_df[list(column_mapping.keys())]
    cons_booking_final_df = cons_booking_df.rename(columns=column_mapping)
    print(cons_booking_final_df.dtypes)
    print(cons_booking_final_df.head(5))
    return cons_booking_df


def get_config():
    cd = os.getcwd()
    print(cd)
    config_dir = os.path.join(cd, "Config")
    config_file_path = os.path.join(config_dir, "config.json")

    # Load configuration
    with open(config_file_path, "r") as config_file:
        config = json.load(config_file)

    return config


def get_additive_raw_data(line_id, config, date, to_date, connection):
    start_time = date - timedelta(days=1)
    # The additive table holds real time. The B shift of the last foundry day runs until 07:00 of the NEXT
    # calendar day, so read up to that point (the old limit, midnight, cut off the 00:00-07:00 rows and the
    # SMC rows of that period were matched to the last row before midnight).
    end_time = datetime.combine(to_date + timedelta(days=1), get_shift_cutoff(config))

    df_add = pd.read_sql("SELECT * FROM additive_data_v2 WHERE datetime BETWEEN %s AND %s ORDER BY datetime",
        connection,
        params=[start_time, end_time]
    )

    #df_add = pd.read_sql("SELECT * FROM additive_data_v2 where datetime>=%s", connection, params=[date])
    df_add["datetime"] = pd.to_datetime(df_add["datetime"], errors="coerce")
    # keep real-time order, the forward/back fill in clean_actual_columns depends on it
    df_add = df_add.sort_values('datetime').reset_index(drop=True)
    # real calendar time, kept for merging with the SMC rows (the foundry-date based 'datetime' below puts
    # 00:00 right next to 23:59 of the day before and 07:00 right next to 06:59, which mixes shifts)
    df_add['actual_datetime'] = df_add['datetime']
    app.logger.info(f'additive data: {df_add.shape}')

    df_add = date_adjust(df_add, "datetime", True, config)

    # Define column pairs for cleaning
    column_pairs = [
        ("New_Sand_Set_kgs", "New_Sand_Act_Kgs"),
        ("Bentonite_Set_Kgs", "Bentonite_Act_Kgs"),
        ("Return_Sand_Set_Kgs", "Return_Sand_Act_Kgs"),
        ("Fine_Dust_Set_Kgs", "Fine_Dust_Act_Kgs"),
        ("Coal_Dust_Set_Kgs", "Coal_Dust_Act_Kgs"),
        ("Water_Dosing_Set_Litre", "Water_Dosing_Act_Litre"),
    ]

    df_add = clean_actual_columns(df_add, column_pairs)

    # Rename columns according to config
    column_renaming = config["columns_to_rename"]
    df_add.rename(columns=column_renaming, inplace=True)
    print("Renamed columns:", df_add.columns.tolist())
    #df_add = df_add.sort_values('datetime')
    df_add = df_add.sort_values('actual_datetime').reset_index(drop=True)
    print(df_add['datetime'].isnull().sum())
    print(df_add.head(5))
    return df_add


def date_adjust(data: pd.DataFrame, col_name: str, to_foundry: bool, config):
    shift_cutoff = pd.to_datetime(config["shift_time"]["A"][0]).time()
    multiplier = 1 if to_foundry else -1

    time_mask = data[col_name].dt.time < shift_cutoff
    data["datetime"] = data["datetime"] + pd.to_timedelta(time_mask.astype(int) * -1 * multiplier, unit='D')
    return data


def clean_actual_columns(df: pd.DataFrame, column_pairs: List[Tuple[str, str]]) -> pd.DataFrame:
    for set_col, act_col in column_pairs:
        df[set_col] = pd.to_numeric(df[set_col], errors='coerce')
        df[act_col] = pd.to_numeric(df[act_col], errors='coerce')

        mask = (df[set_col] != 0) & (df[act_col] <= 0)
        df.loc[mask, act_col] = np.nan

        temp_col = df[act_col].replace(0, np.nan)
        filled = temp_col.ffill().bfill()
        df[act_col] = df[act_col].combine_first(filled)
        df.loc[df[set_col] == 0, act_col] = 0

    return df


def run_rba_etl(line_id, from_date, to_date):
    response = dict()
    connection = None

    try:
        line = get_foundry_line(line_id)
        if not line.scada_db_properties_json:
            # This line has no plant database, so there is nothing to load
            app.logger.warning(f"RBA additive ETL skipped, no plant database settings for foundry line {line_id}")
            return {"status": 200, "message": "skipped: no plant database settings",
                    "latest_timestamp": None, "additive_data": []}

        scada_db_props = get_scada_db_props(line, line_id)

        # Database connection parameters
        # db_config = scada_db_props["dbName"]
        DB_USER = scada_db_props["username"]
        DB_PASSWORD = scada_db_props["password"]
        DB_HOST = scada_db_props["host"]
        DB_PORT = scada_db_props["port"]
        DB_NAME = scada_db_props["dbName"]

        # Create database engine for pandas
        # engine = create_engine(f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}")

        # Create a direct pymysql connection for more efficient execution and transactions
        connection = pymysql.connect(
            host=DB_HOST,
            port=int(DB_PORT),
            user=DB_USER,
            password=DB_PASSWORD,
            database=DB_NAME,
            cursorclass=pymysql.cursors.DictCursor
        )

        df, latest_timestamp = process_rba_additive_etl(line_id, from_date, to_date, connection)

        column_mapping = {
            "timestamp": "timeStamp",
            "date" : "date",
            "shift": "shift",
            "mixer_name": "mixerName",
            "batch_counter": "batchCounter",
            "component_id": "componentId",
            "recycle_sand_set_point": "recycleSandSetPoint",
            "recycle_sand_actual": "recycleSandActual",
            "bentonite_set_point": "bentoniteSetPoint",
            "bentonite_actual": "bentoniteActual",
            "coal_dust_set_point": "coalDustSetPoint",
            "coal_dust_actual": "coalDustActual",
            "fss_set_point": "fssSetPoint",
            "fss_actual": "fssActual",
            "water_set_point": "waterSetPoint",
            "water_actual": "waterActual",
            "inert_fines_set_point": "inertFinesSetPoint",
            "inert_fines_actual": "inertFinesActual",
            "compactability_smc_pct": "compactabilitySmcPct",
            "cosp_percentage_pct": "cospPercentagePct",
            "temperature_c": "temperatureC",
            "total_seconds": "totalSeconds",
            "total_water_ltr": "totalWaterLtr",
            "moisture_smc_pct": "moistureSmcPct",
            "wd1_ltr": "wd1Ltr",
            "co1_pct": "co1Pct"
        }
        df = df.rename(columns=column_mapping)
        df["time"] = df["time"].apply(lambda x: x.isoformat() if pd.notnull(x) else None)
        # NaN is not valid JSON and the Java caller rejects the whole reply, so send null
        df = df.astype(object).where(df.notna(), None)

        response["status"] = 200
        response["message"] = "success"
        response['latest_timestamp'] = latest_timestamp
        response['additive_data'] = df.to_dict(orient='records')
    except Exception as e:
        app.logger.error(f"ETL failed: {e}")
        response["status"] = 500
        response["message"] = f"ETL failed:  {e}"
        # The Java caller reads this list even when the ETL fails
        response["additive_data"] = []
        traceback.print_exc()
    finally:
        if connection is not None:
            connection.close()
            app.logger.info("Database connection closed.")

    return response



def process_rba_additive_etl(line_id, from_date, to_date, connection):
    config = get_config()

    prev_date = to_date - timedelta(days=1)
    df_add = get_additive_raw_data(line_id, config, from_date, to_date, connection)
    smc_df = get_smc_data(line_id, prev_date, to_date)
    smc_df = smc_data_processing_rba(smc_df, config)
    # smc_df is already sorted by 'actual_datetime' (real time), which is the merge key below
    prod_data = get_consumption_bookings(line_id, prev_date, to_date)

    last_timestamp = get_last_processed_timestamp(connection)
    if last_timestamp:
        app.logger.info(f"Last processed timestamp: {last_timestamp}")
    else:
        app.logger.info("First run or no timestamp found in logger.")

    # Merge the datasets using datetime as the key
    # Match each SMC row with the nearest additive row in REAL time. The additive side's foundry-date
    # 'datetime' is left out of the merge so the SMC 'datetime' column is not duplicated.
    matched_df = pd.merge_asof(
        smc_df,
        df_add.drop(columns=['datetime']),
        on='actual_datetime',
        direction='nearest',
    )

    matched_df = matched_df.sort_values(['date', 'time'])

    # Process product data for component lookup
    print("Processing component data...")
    #prod_data['StartTime'] = pd.to_datetime(prod_data['date'] + pd.to_timedelta(prod_data['start_time']))
    # Booking times are clock times of the booking's foundry date. A B-shift booking that runs past midnight
    # (e.g. 21:49 -> 06:03) ends on the next calendar day, so convert to real time like the SMC rows.
    cutoff = get_shift_cutoff(config)
    prod_data['StartTime'] = prod_data.apply(
        lambda row: to_real_datetime(row['date'], row['start_time'], row['shift'], cutoff), axis=1)
    prod_data['EndTime'] = prod_data.apply(
        lambda row: to_real_datetime(row['date'], row['end_time'], row['shift'], cutoff), axis=1)
    #prod_data['EndTime'] = pd.to_datetime(prod_data['date'] + pd.to_timedelta(prod_data['end_time']))

    '''
    def get_component_id(dt):
        # Extract the date from the timestamp
        current_date = dt.date()

        # Filter prod_data for only that date
        day_data = prod_data[prod_data['date'].dt.date == current_date]

        for _, row in day_data.iterrows():
            start = row['StartTime']
            end = row['EndTime']

            # Handle midnight crossing
            if end < start:
                if dt >= start or dt <= end:
                    return row['component_id']
            else:
                if start <= dt <= end:
                    return row['component_id']
        return None
    '''

    def get_component_id(dt, prod_data, tolerance_minutes=45, debug=False):
        """
        Returns the ComponentId for datetime `dt` from prod_data (already in foundry time).
        - Exact match wins.
        - If dt lies between components, prefer *previous* component (never the next one).
        - Tolerance only applies backward (after end time).
        """
        if pd.isna(dt):
            return None

        dt = pd.to_datetime(dt, errors='coerce')
        if pd.isna(dt):
            return None

        df = prod_data.copy()
        df['StartTime'] = pd.to_datetime(df['StartTime'], errors='coerce')
        df['EndTime'] = pd.to_datetime(df['EndTime'], errors='coerce')

        nearest_component = None
        min_diff_seconds = float('inf')

        for _, row in df.iterrows():
            comp = row.get('component_id', None)
            if comp is None:
                continue

            start = row['StartTime']
            end = row['EndTime']
            if pd.isna(start) or pd.isna(end):
                continue

            # Handle intervals crossing midnight
            if end < start:
                end += timedelta(days=1)

            # --- Exact match ---
            if start <= dt <= end:
                if debug:
                    print(f" Exact match: {comp} ({start.time()} - {end.time()})")
                return comp

            # --- If dt is after end (backward tolerance) ---
            if dt > end:
                diff = (dt - end).total_seconds()
                if diff <= tolerance_minutes * 60 and diff < min_diff_seconds:
                    nearest_component = comp
                    min_diff_seconds = diff
                    if debug:
                        print(f"⬅️  Using previous component {comp}, diff={diff / 60:.1f} min")

            # --- If dt < start (future interval) ---
            # Skip — foundry rule: do not pick future component before it starts
            elif dt < start:
                continue

        if debug:
            if nearest_component:
                print(f"Final chosen component: {nearest_component}")
            else:
                print("No component found within tolerance")

        return nearest_component

    # Apply the component lookup function
    print("Matching components to time ranges...")
    #matched_df['component_id'] = matched_df['datetime'].apply(get_component_id)
    matched_df['component_id'] = matched_df['actual_datetime'].apply(
        lambda dt: get_component_id(dt, prod_data, tolerance_minutes=30)
    )
    matched_df['mixer_name'] = config['Mixer Name']

    # Select only the needed columns
    df = matched_df[config["columns_to_select"]]
    df['water_actual'] = df['total_water']

    df['date'] = pd.to_datetime(df['date'])
    df['time'] = pd.to_timedelta(df['time'].astype(str)).apply(lambda x: (datetime.min + x).time())

    df['timestamp'] = df.apply(compute_actual_datetime, axis=1)
    df['date'] = df['date'].dt.date

    # Sort by timestamp
    df = df.sort_values(by=['timestamp'])

    # Rename columns to match the target database schema
    output_columns = config["output_columns"].copy()

    # Ensure timestamp is included in output columns mapping
    if 'timestamp' not in output_columns:
        output_columns['timestamp'] = 'timestamp'

    # Apply column renaming
    df.rename(columns=output_columns, inplace=True)

    float_cols = df.select_dtypes(include=['float64']).columns
    df[float_cols] = df[float_cols].round(2)

    #for smc cols which hold str as object, so need conversion
    cols_to_round = [
        'compactability_smc_pct', 'cosp_percentage_pct', 'temperature_c',
        'total_seconds', 'total_water_ltr', 'moisture_smc_pct',
        'wd1_ltr', 'co1_pct', 'water_actual'
    ]

    # Convert to float and round to 2 decimal places
    for col in cols_to_round:
        df[col] = pd.to_numeric(df[col], errors='coerce').round(2)

    # Filter out records that already exist in the database
    if last_timestamp is not None:
        new_records = df[df['timestamp'] > last_timestamp]
        old_records = df[df['timestamp'] <= last_timestamp]
        print(f"Total records: {len(df)}")
        print(f"Records already in database: {len(old_records)}")
        print(f"New records to insert: {len(new_records)}")
        df = new_records

    # If no new records, return empty dataframe with the latest timestamp
    if len(df) == 0:
        print("No new records to insert.")
        return df, None

    # Get the latest timestamp from the new records
    latest_timestamp = df['timestamp'].max()

    # Show sample data
    print("Sample of new data to be inserted:")
    print(df.head())

    # Check column names match the target schema
    print("Final columns for DB insert:", df.columns.tolist())

    # Insert data to the correct table with timestamp column, but only if there are new records
    if not df.empty:
        print(f"Writing {len(df)} new records to table")

        # Insert a new log entry with the latest timestamp
        if latest_timestamp:
            insert_logger_entry(connection, latest_timestamp)

        print("ETL process completed successfully.")
    else:
        print("No new data to insert. ETL skipped.")

    return df, latest_timestamp



# Assign shift based on time
def assign_shift(row, config):
    shift_a_start = datetime.strptime(config["shift_time"]["A"][0], "%H:%M:%S").time()
    shift_b_start = datetime.strptime(config["shift_time"]["B"][0], "%H:%M:%S").time()

    if shift_a_start <= row.time() < shift_b_start:
        return 'A'
    else:
        return 'B'


# Create the timestamp column properly accounting for shift
def compute_actual_datetime(row):
    base_datetime = datetime.combine(row['date'], row['time'])

    if row['shift'] == 'B' and row['time'] < datetime.strptime("07:00", "%H:%M").time():
        return base_datetime + timedelta(days=1)
    else:
        return base_datetime


def insert_logger_entry(connection, timestamp):
    """Insert a new row in the logger table with the current timestamp"""
    try:
        with connection.cursor() as cursor:
            sql = "INSERT INTO additive_report_dummy_logger_id (last_timestamp) VALUES (%s)"
            cursor.execute(sql, (timestamp,))

        connection.commit()
        print(f"New logger entry created: Last timestamp = {timestamp}")
    except Exception as e:
        print(f"Error inserting logger entry: {e}")
        connection.rollback()

def run_etl(customer_id, line_id, from_date, to_date):
    response = None
    customer = read_customer(customer_id)
    app.logger.info(f'customer: {customer.name}')
    if 'munjal' in customer.name.lower() and 'kiriu' in customer.name.lower():
        response = run_munjal_etl(line_id, from_date, to_date)
    elif 'rba' in customer.name.lower():
        response = run_rba_etl(line_id, from_date, to_date)
    elif 'mcie' in customer.name.lower():
        response = run_mcie_etl(line_id, from_date, to_date)
    else:
        app.logger.error("Additive ETL is not enabled for customer: " + customer.name)

    return response


def smc_data_preprocessing_munjal(smc_df, config):
    #smc_df['Date']=smc_df['date'].astype(str)
    #smc_df['Datetime']=smc_df['Date']+" "+ smc_df['time']

    smc_df['Datetime'] = smc_df.apply(
        lambda row: datetime.combine(row['Date'], row['Time']),
        axis=1
    )

    smc_df['Batch Counter'] = smc_df.groupby(config['Batch_reset']).cumcount() + 1

    smc_df['Datetime'] = pd.to_datetime(smc_df['Datetime'],format='%Y-%m-%d %H:%M')
    print(smc_df.head())


def get_scada_data(line_id, from_date, to_date, config):
    cond = and_(ScadaData.foundry_line_pkey == line_id, ScadaData.date >= from_date, ScadaData.date <= to_date)
    # columns = ['date', 'time', 'component_id', 'additive_json']
    qry = global_thread_local.SESSION.query(ScadaData).filter(cond)

    scada_data = qry.all()
    app.logger.info("total scada data row: %d", len(scada_data))
    '''
    if scada_data is None or len(scada_data) == 0:
        raise SandmanError("Scada data not found")
    '''

    scada_data_sets = []
    for scada in scada_data:
        scada_dict = dict()
        scada_dict['Date'] = scada.date
        scada_time_hrsmins = datetime.strptime(scada.time.strftime("%H:%M"), "%H:%M")
        scada_dict['Time'] = scada_time_hrsmins.strftime("%H:%M")
        scada_dict['Component Id'] = scada.component_id
        if scada.additive_json is not None:
            additive_map = json.loads(scada.additive_json)

            if 'bentonite' in additive_map:
                scada_dict['Bentonite'] = additive_map['bentonite']
            if 'coal' in additive_map:
                scada_dict['Coal'] = additive_map['coal']
            if 'newSand' in additive_map:
                scada_dict['NewSand'] = additive_map['newSand']
            if 'freshSilicaSand' in additive_map:
                scada_dict['NewSand'] = additive_map['freshSilicaSand']

        scada_data_sets.append(scada_dict.copy())

    scada_df = pd.DataFrame(scada_data_sets)

    skip_conv_columns = ['Date', 'Time', 'Component Id', 'pkey', '_sa_instance_state']
    decimal_cols = [col for col, dt in scada_df.dtypes.items() if dt == object]
    for column in decimal_cols:
        if column not in skip_conv_columns:
            scada_df[column] = scada_df[column].astype(float)
    '''
    if config["is_scada"]:
        try:
            #scada_df = scada_df[scada_df['Component Id'].isin(list(comp_df['Component ID'].unique()))]
            if config["scada_component_name"]:
                scada_df = scada_df[scada_df["Component Id"].isin(list(
                    comp_df[config["comp_master_cols"]["comp_name"]].unique()))]
            else:
                scada_df = scada_df[scada_df["Component Id"].isin(list(
                    comp_df[config["comp_master_cols"]["component_id"]].unique()))]
        except (NameError, KeyError):
            scada_df = None
    else:
        scada_df = None
    '''

    scada_df['Datetime'] = pd.to_datetime(scada_df['Date'].astype(str)
                                          + " " + scada_df['Time'], format='%Y-%m-%d %H:%M')
    scada_df= date_adjust_scada(scada_df,"Datetime",True, config)

    rename_dict = get_column_mapping(config['columns_to_rename'])
    scada_df.rename(columns = rename_dict,inplace =True)

    return scada_df



def date_adjust_scada(data: pd.DataFrame, col_name: str, to_foundry: bool, config):
    shift_cutoff = pd.to_datetime(config["shift_time"]["A"][0]).time()
    multiplier = 1 if to_foundry else -1

    time_mask = data[col_name].dt.time < shift_cutoff

    data["Datetime"] = data["Datetime"] + pd.to_timedelta(time_mask.astype(int) * -1 * multiplier, unit='D')
    return data


def get_column_mapping(dict1):
    rename_dict = {}
    for key,value in dict1.items():
        rename_dict[value] = key
    return rename_dict


def get_munjal_config():
    cd = os.getcwd()
    print(cd)
    config_dir = os.path.join(cd, "Config")
    config_file_path = os.path.join(config_dir, "munjal_config.json")

    # Load configuration
    with open(config_file_path, "r") as config_file:
        config = json.load(config_file)

    return config


def run_munjal_etl(line_id, from_date, to_date):
    config = get_munjal_config()

    prev_date = to_date - timedelta(days=1)
    smc_df = get_smc_data(line_id, prev_date, to_date)

    column_maps = {'date': 'Date', 'time': 'Time', 'shift': 'Shift',
                   "co_final_percentage" : "Compactability SMC (%)",
                   "cosp_percent": "COSP Percentage (%)",
                   "temp_st1c": "Temperature (C)",
                   "total_seconds": "Total Seconds (seconds)",
                   "total_water": "Total Water (ltr)",
                   "moisture_percentage": "Moisture SMC (%)",
                   "wd1": "WD1 (ltr)",
                   "co1": "CO1 (%)"
                   }
    smc_df = smc_df.rename(columns=column_maps)
    smc_data_preprocessing_munjal(smc_df, config)
    scada_df = get_scada_data(line_id, prev_date, to_date, config)

    smc_df = smc_df.sort_values('Datetime')
    scada_df = scada_df.sort_values('Datetime')

    matched_df = pd.merge_asof(
        smc_df,
        scada_df,
        on='Datetime',
        direction='forward'
    )

    matched_df['Mixer Name'] = config['Mixer Name']

    matched_df['Water Actual'] = matched_df['Total Water (ltr)']
    matched_df.rename(columns={'Date_x': 'Date', 'Time_x': 'Time'}, inplace=True)
    matched_df['Recycle sand Actual'] = 2500

    matched_df['Date'] = pd.to_datetime(matched_df['Date'], format='%Y-%m-%d')
    matched_df['Time'] = pd.to_datetime(matched_df['Time'].astype(str)).dt.time

    def compute_actual_datetime_munjal(row):
        base_date = row['Date']
        time = row['Time']
        shift = row['Shift']
        base_datetime = datetime.combine(base_date, time)

        # Only shift date forward for early morning times
        if shift == 'C' and time < datetime.strptime("07:00", "%H:%M").time() and time < datetime.strptime("23:00",
                                                                                                           "%H:%M").time():
            return base_datetime + timedelta(days=1)
        else:
            return base_datetime

    matched_df['timestamp'] = matched_df.apply(compute_actual_datetime_munjal, axis=1)
    matched_df = matched_df.sort_values(by=['timestamp'])

    # matched_df.to_excel("matched_data.xlsx", index=False)
    df = matched_df[config["columns_to_select"]]

    # Convert columns to appropriate data types
    float_cols = df.select_dtypes(include=['float64']).columns
    df[float_cols] = df[float_cols].round(2)

    # Optional: Format Date before saving
    #df['Date'] = pd.to_datetime(df['Date']).dt.strftime('%Y-%m-%d')
    #df['timestamp'] = df['timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')
    print(df.dtypes)
    df["Time"] = df["Time"].apply(
        lambda t: t.strftime("%H:%M:%S") if pd.notnull(t) else None
    )
    print(df[['timestamp', 'Date']].head())

    mapping = {
        "timestamp": "timeStamp",
        "Date": "date",
        "Time": "time",
        "Shift": "shift",
        "Mixer Name": "mixerName",
        "Batch Counter": "batchCounter",
        "Component ID": "componentId",
        "Recycle sand Actual": "recycleSandActual",
        "Bentonite Actual": "bentoniteActual",
        "Coal Dust Actual": "coalDustActual",
        "FSS Actual": "fssActual",
        "Water Actual": "waterActual",
        "Compactability SMC (%)": "compactabilitySmcPct",
        "COSP Percentage (%)": "cospPercentagePct",
        "Temperature (C)": "temperatureC",
        "Total Seconds (seconds)": "totalSeconds",
        "Total Water (ltr)": "totalWaterLtr",
        "Moisture SMC (%)": "moistureSmcPct",
        "WD1 (ltr)": "wd1Ltr",
        "CO1 (%)": "co1Pct"
    }

    df = df.rename(columns=mapping)

    response = dict()
    response["status"] = 200
    response["message"] = "success"
    #response['latest_timestamp'] = latest_timestamp
    response['additive_data'] = df.to_dict(orient='records')

    return  response


def run_mcie_etl(line_id, from_date, to_date):
    response = dict()
    connection = None

    try:
        line = get_foundry_line(line_id)
        scada_db_props = get_scada_db_props(line, line_id)

        # Database connection parameters
        # db_config = scada_db_props["dbName"]
        DB_USER = scada_db_props["username"]
        DB_PASSWORD = scada_db_props["password"]
        DB_HOST = scada_db_props["host"]
        DB_PORT = scada_db_props["port"]
        DB_NAME = scada_db_props["dbName"]

        # Create a direct pymysql connection for more efficient execution and transactions
        connection = pymysql.connect(
            host=DB_HOST,
            port=int(DB_PORT),
            user=DB_USER,
            password=DB_PASSWORD,
            database=DB_NAME,
            cursorclass=pymysql.cursors.DictCursor
        )

        df, latest_timestamp = process_mcie_dditive_etl(line_id, from_date, to_date, connection)

        column_mapping = {
            "timestamp": "timeStamp",
            "date": "date",
            "shift": "shift",
            "mixer_name": "mixerName",
            "batch_counter": "batchCounter",
            "component_id": "componentId",
            "recycle_sand_set_point": "recycleSandSetPoint",
            "recycle_sand_actual": "recycleSandActual",
            "bentonite_set_point": "bentoniteSetPoint",
            "bentonite_actual": "bentoniteActual",
            "coal_dust_set_point": "coalDustSetPoint",
            "coal_dust_actual": "coalDustActual",
            "fss_set_point": "fssSetPoint",
            "fss_actual": "fssActual",
            "water_set_point": "waterSetPoint",
            "water_actual": "waterActual",
            "inert_fines_set_point": "inertFinesSetPoint",
            "inert_fines_actual": "inertFinesActual",
            "compactability_smc_pct": "compactabilitySmcPct",
            "cosp_percentage_pct": "cospPercentagePct",
            "temperature_c": "temperatureC",
            "total_seconds": "totalSeconds",
            "total_water_ltr": "totalWaterLtr",
            "moisture_smc_pct": "moistureSmcPct",
            "wd1_ltr": "wd1Ltr",
            "co1_pct": "co1Pct"
        }
        df = df.rename(columns=column_mapping)
        df["time"] = df["time"].apply(lambda x: x.isoformat() if pd.notnull(x) else None)

        response["status"] = 200
        response["message"] = "success"
        response['latest_timestamp'] = latest_timestamp
        response['additive_data'] = df.to_dict(orient='records')
    except Exception as e:
        app.logger.error(f"ETL failed: {e}")
        response["status"] = 500
        response["message"] = f"ETL failed:  {e}"
        # The Java caller reads this list even when the ETL fails
        response["additive_data"] = []
        traceback.print_exc()
    finally:
        if connection is not None:
            connection.close()
            app.logger.info("Database connection closed.")

    return response


def process_mcie_dditive_etl(line_id, from_date, to_date, connection):
    app.logger.info("Invoking MCIE Additive ETL!!")
    last_timestamp = get_last_processed_timestamp(connection)
    if last_timestamp:
        app.logger.info(f"Last processed timestamp: {last_timestamp}")
    else:
        app.logger.info("First run or no timestamp found in logger.")

    config = get_mcie_config()

    prev_date = to_date - timedelta(days=1)
    smc_df = get_smc_data(line_id, prev_date, to_date)

    df_add = get_scada_raw_data(from_date, config, connection)

    prod_data = get_consumption_bookings(line_id, prev_date, to_date)

    smc_df = smc_data_preprocessing_mcie(smc_df, config)
    smc_df = smc_df.sort_values('datetime').reset_index(drop=True)
    df_add = df_add.sort_values('datetime').reset_index(drop=True)

    print(smc_df['datetime'].isnull().sum())
    print(df_add['datetime'].isnull().sum())

    matched_df = pd.merge_asof(
        smc_df,
        df_add,
        on='datetime',
        direction='nearest',
    )

    matched_df = matched_df.sort_values(['date', 'time'])

    # Process product data for component lookup
    prod_data['StartTime'] = pd.to_datetime(prod_data['date'].astype(str) + " " + prod_data['start_time'].astype(str))
    prod_data['EndTime'] = pd.to_datetime(prod_data['date'].astype(str) + " " + prod_data['end_time'].astype(str))
    #prod_data['StartTime'] = pd.to_datetime(prod_data['date'] + pd.to_timedelta(prod_data['start_time']))
    #prod_data['EndTime'] = pd.to_datetime(prod_data['date'] + pd.to_timedelta(prod_data['end_time']))

    def get_component_id_mcie(dt, prod_data, tolerance_minutes=45, debug=False):
        """
               Returns the ComponentId for datetime `dt` from prod_data (already in foundry time).
               - Exact match wins.
               - If dt lies between components, prefer *previous* component (never the next one).
               - Tolerance only applies backward (after end time).
               """
        if pd.isna(dt):
            return None

        dt = pd.to_datetime(dt, errors='coerce')
        if pd.isna(dt):
            return None

        df = prod_data.copy()
        df['StartTime'] = pd.to_datetime(df['StartTime'], errors='coerce')
        df['EndTime'] = pd.to_datetime(df['EndTime'], errors='coerce')

        nearest_component = None
        min_diff_seconds = float('inf')

        for _, row in df.iterrows():
            comp = row.get('ComponentId', None)
            if comp is None:
                continue

            start = row['StartTime']
            end = row['EndTime']
            if pd.isna(start) or pd.isna(end):
                continue

            # Handle intervals crossing midnight
            if end < start:
                end += timedelta(days=1)

            # --- Exact match ---
            if start <= dt <= end:
                if debug:
                    print(f" Exact match: {comp} ({start.time()} - {end.time()})")
                return comp

            # --- If dt is after end (backward tolerance) ---
            if dt > end:
                diff = (dt - end).total_seconds()
                if diff <= tolerance_minutes * 60 and diff < min_diff_seconds:
                    nearest_component = comp
                    min_diff_seconds = diff
                    if debug:
                        print(f"⬅️  Using previous component {comp}, diff={diff / 60:.1f} min")

            # --- If dt < start (future interval) ---
            # Skip — foundry rule: do not pick future component before it starts
            elif dt < start:
                continue

        if debug:
            if nearest_component:
                print(f"Final chosen component: {nearest_component}")
            else:
                print("No component found within tolerance")

        return nearest_component

    matched_df['component_id'] = matched_df['datetime'].apply(
        lambda x: get_component_id_mcie(x, prod_data, tolerance_minutes=45, debug=False))
    matched_df['mixer_name'] = config['Mixer Name']
    matched_df['water_actual'] = matched_df['total_water']
    df = matched_df[config["columns_to_select"]]

    df['date'] = pd.to_datetime(df['date'])
    df['time'] = pd.to_timedelta(df['time'].astype(str)).apply(lambda x: (datetime.min + x).time())

    df['timestamp'] = df.apply(compute_actual_datetime_mcie, axis=1)
    df['date'] = df['date'].dt.date

    df = df.sort_values(by=['timestamp'])

    # Rename columns to match the target database schema
    output_columns = config["output_columns"].copy()

    # Ensure timestamp is included in output columns mapping
    if 'timestamp' not in output_columns:
        output_columns['timestamp'] = 'timestamp'

    # Apply column renaming
    df.rename(columns=output_columns, inplace=True)

    float_cols = df.select_dtypes(include=['float64']).columns
    df[float_cols] = df[float_cols].round(2)

    # Show sample data
    print("Sample of new data to be inserted:")
    print(df.head())

    # Filter out records that already exist in the database
    if last_timestamp is not None:
        new_records = df[df['timestamp'] > last_timestamp]
        old_records = df[df['timestamp'] <= last_timestamp]
        print(f"Total records: {len(df)}")
        print(f"Records already in database: {len(old_records)}")
        print(f"New records to insert: {len(new_records)}")
        df = new_records

    # If no new records, return empty dataframe with the latest timestamp
    if len(df) == 0:
        print("No new records to insert.")
        return df, None

    # Get the latest timestamp from the new records
    latest_timestamp = df['timestamp'].max()

    # Check column names match the target schema
    print("Final columns for DB insert:", df.columns.tolist())

    # Insert data to the correct table with timestamp column, but only if there are new records
    if not df.empty:
        print(f"Writing {len(df)} new records to table")

        # Insert a new log entry with the latest timestamp
        if latest_timestamp:
            insert_logger_entry(connection, latest_timestamp)

        print("MCIE ETL process completed successfully.")
    else:
        print("No new data to insert. MCIE ETL skipped.")

    return df, latest_timestamp


def get_mcie_config():
    cd = os.getcwd()
    print(cd)
    config_dir = os.path.join(cd, "Config")
    config_file_path = os.path.join(config_dir, "mcie_config.json")

    # Load configuration
    with open(config_file_path, "r") as config_file:
        config = json.load(config_file)

    return config


def compute_actual_datetime_mcie(row):
    base_date = row['date']
    time = row['time']
    shift = row['shift']
    base_datetime = datetime.combine(base_date, time)

    # Only shift date forward for early morning times
    if shift == 'C' and time < datetime.strptime("07:00", "%H:%M").time() and time < datetime.strptime("23:00", "%H:%M").time():
        return base_datetime + timedelta(days=1)
    else:
        return base_datetime


def smc_data_preprocessing_mcie(smc_df, config):
    smc_df['date'] = smc_df['date'].astype(str)
    #smc_df['datetime'] = pd.to_datetime(smc_df['date']) + pd.to_timedelta(smc_df['time'])
    smc_df['datetime'] = pd.to_datetime(smc_df['date'].astype(str) + " " + smc_df['time'].astype(str))
    smc_df['batch_counter'] = smc_df.groupby(config['Batch_reset']).cumcount() + 1
    smc_df['datetime'] = pd.to_datetime(smc_df['datetime'], format='%Y-%m-%d %H:%M')
    return smc_df


def get_scada_raw_data(date, config, connection):
    start_time = date - timedelta(days=1)
    #end_time = datetime.now()

    df_add = pd.read_sql("SELECT * FROM scada_data WHERE DATE(datetime) BETWEEN %s AND %s",
        connection,
        params=[start_time, date]
    )

    df_add["datetime"] = pd.to_datetime(df_add["datetime"], errors="coerce")
    app.logger.info(f'mcie sacad raw data: {df_add.shape}')

    df_add = date_adjust(df_add, "datetime", True, config)

    column_pairs = [
        ('Bentonite_set_value', 'Bentonite_actual_value'),
        ("return_sand_capacity_set", "return_sand_capacity_actual"),
        ("Fines_set_value", "Fines_actual_value"),
        ("coal_dust_set_value", "coal_dust_actual_value")
    ]

    df_add = clean_actual_columns(df_add, column_pairs)

    # Rename columns according to config
    column_renaming = config["columns_to_rename"]
    df_add.rename(columns=column_renaming, inplace=True)
    print("Renamed columns:", df_add.columns.tolist())
    # df_add = df_add.sort_values('datetime')
    df_add = df_add.sort_values('datetime').reset_index(drop=True)
    print(df_add['datetime'].isnull().sum())
    print(df_add.head(5))
    return df_add
