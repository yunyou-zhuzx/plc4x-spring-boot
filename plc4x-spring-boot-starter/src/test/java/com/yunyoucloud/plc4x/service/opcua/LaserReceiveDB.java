package com.yunyoucloud.plc4x.service.opcua;

import com.yunyoucloud.plc4x.core.annotations.PlcVariable;
import com.yunyoucloud.plc4x.core.enums.EDataType;
import com.yunyoucloud.plc4x.core.enums.PlcDisplayType;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

import java.util.Objects;

@Slf4j
@Data
@ToString
@NoArgsConstructor
@Accessors(chain = true)
public class LaserReceiveDB {

	/**
	 * 心跳
	 */
	private Boolean bHeart = false;

	/**
	 * 是否整个对象写入
	 */
	private Boolean isAllWrite = true;

	/**
	 * 联机模式 1:允许联机，0:不允许联机
	 */
//	@PlcVariable(
//		type = EDataType.INT16,
//		address = "ns=1;s=P1571",
//		display = "模式",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "0-单机模式,1-联机模式",
//		sort = 10,
//		onlyRead = true
//	)
	private Short mode;

	/**
	 * 设备状态 1-待机；2-运行；3-暂停；4-一级报警； 5-二级报警；
	 */
//	@PlcVariable(
//		type = EDataType.INT16,
//		address = "ns=1;s=status",
//		display = "设备状态",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "1-待机,2-运行,3-暂停,4-一级报警,5-二级报警",
//		sort = 1,
//		onlyRead = true
//	)
	private Short laserDeviceStatus;

	/**
	 * 上平台物料状态 0-物料,1-有原料,2-有成品,3-半成品
	 */
//	@PlcVariable(
//		type = EDataType.FLOAT64,
//		address = "ns=1;s=P572",
//		display = "上平台物料状态",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "0.0-无料,1.0-有原料,2.0-有成品,3.0-半成品",
//		sort = 3
//	)
	private Double upPlatformMaterialStatus;

	/**
	 * 下平台物料状态 0-物料,1-有原料,2-有成品,3-半成品
	 */
//	@PlcVariable(
//		type = EDataType.FLOAT64,
//		address = "ns=1;s=P573",
//		display = "下平台物料状态",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "0.0-无料,1.0-有原料,2.0-有成品,3.0-半成品",
//		sort = 4
//	)
	private Double downPlatformMaterialStatus;

	/**
	 * 装载条件 0-不满足装卸条件,1-满足装料条件,2-满足卸料条件
	 */
//	@PlcVariable(
//		type = EDataType.FLOAT64,
//		address = "ns=1;s=P590",
//		display = "装载条件",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "0.0-不满足装卸条件,1.0-满足装料条件,2.0-满足卸料条件",
//		sort = 11,
//		onlyRead = true
//	)
	private Double loadStatus;

	/**
	 * 就绪状态 0-未就绪,1-可以切割,2-可以换台,3-可以执行任务最后一次换台
	 */
//	@PlcVariable(
//		type = EDataType.FLOAT64,
//		address = "ns=1;s=P593",
//		display = "就绪状态",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "0.0-未就绪,1.0-可以切割,2.0-可以换台,3.0-可以执行任务最后一次换台",
//		sort = 2,
//		onlyRead = true
//	)
	private Double readyStatus;

	/**
	 * 加工状态 0-未加工,1-加工完成,2-加工中
	 */
	private Short processStatus;

	public static final String PROCESS_STATUS_FIELD_NAME = "processStatus";

	/**
	 * 工作台状态 0-位置异常,1-上内下外,2-上外下内,3-交换中
	 */
	private Short platformStatus;

	public static final String PLATFORM_STATUS_FIELD_NAME = "platformStatus";

//	@PlcVariable(
//		type = EDataType.FLOAT64,
//		address = "ns=1;s=P570",
//		display = "上工作台状态",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "0.0-未就位,1.0-在切割区,2.0-在装卸区,3.0-异常",
//		sort = 7,
//		onlyRead = true
//	)
	private Double upPlatformStatus;

//	@PlcVariable(
//		type = EDataType.FLOAT64,
//		address = "ns=1;s=P571",
//		display = "下工作台状态",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "0.0-未就位,1.0-在切割区,2.0-在装卸区,3.0-异常",
//		sort = 8,
//		onlyRead = true
//	)
	private Double downPlatformStatus;

	@PlcVariable(
		type = EDataType.FLOAT64,
		address = "ns=1;s=HMI_ProgramProcess",
		display = "加工进度",
		displayType = PlcDisplayType.STR,
		sort = 12
	)
	private Double processPercent;

	/**
	 * 切割程序位置
	 */
	@PlcVariable(
		type = EDataType.STRING,
		address = "ns=1;s=filePath",
		display = "切割程序",
		displayType = PlcDisplayType.STR,
		sort = 9,
		onlyRead = true
	)
	private String programPosition;

	/**
	 * 工艺参数位置
	 */
	@PlcVariable(
		type = EDataType.STRING,
		address = "ns=1;s=techParamName",
		display = "工艺参数",
		displayType = PlcDisplayType.STR,
		sort = 10,
		onlyRead = true
	)
	private String techParamPosition;

	private String taskCode;

	/**
	 * 覆盖 ProcessStatus 的值，这个值是由多个值决定的
	 * 0-未加工,1-加工完成,2-加工中
	 *
	 * @return ProcessStatus
	 */
	public Short getProcessStatus() {
		try {
			// 0-位置异常,1-上内下外,2-上外下内,3-交换中
			final Short laserPlatformStatus = getPlatformStatus();

			// 上内
			if (Objects.equals(laserPlatformStatus, (short) 1)) {
				if (Objects.equals(this.upPlatformMaterialStatus.intValue(), 3)) {
					return 2;
				}
				if (Objects.equals(this.upPlatformMaterialStatus.intValue(), 2)) {
					return 1;
				}
			}

			// 下内
			if (Objects.equals(laserPlatformStatus, (short) 2)) {
				if (Objects.equals(this.downPlatformMaterialStatus.intValue(), 3)) {
					return 2;
				}
				if (Objects.equals(this.downPlatformMaterialStatus.intValue(), 2)) {
					return 1;
				}
			}
		} catch (Exception e) {
			log.error("读取完成信号失败", e);
			return 0;
		}

		return 0;
	}

	/**
	 * 工作台状态 0-位置异常,1-上内下外,2-上外下内,3-交换中
	 */
	public Short getPlatformStatus() {
		if (Objects.isNull(upPlatformStatus) || Objects.isNull(downPlatformStatus)) {
			return (short) 0;
		}

		// 上内下外
		if (Objects.equals(upPlatformStatus.shortValue(), (short) 1) && Objects.equals(downPlatformStatus.shortValue(), (short) 2)) {
			return (short) 1;
		}

		// 上外下内
		if (Objects.equals(upPlatformStatus.shortValue(), (short) 2) && Objects.equals(downPlatformStatus.shortValue(), (short) 1)) {
			return (short) 2;
		}

		return 0;
	}



}
